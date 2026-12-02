"""Metadata-driven Bronze validation orchestrator."""

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from typing import Dict, List, Optional, Tuple
import uuid

from quality.bronze.config import ValidationConfig
from quality.bronze.manifest_repository import (
    ExpectedFileRecord,
    ManifestRepository,
    RegisteredSchema,
)
from quality.bronze.parquet_validator import inspect_parquet, validate_parquet_metrics
from quality.bronze.s3_storage import S3ObjectInfo, S3Storage, sha256_file
from quality.bronze.schema_validator import validate_schema
from quality.bronze.tenant_validator import validate_tenant_and_dataset
from quality.bronze.validation_report import (
    CheckFailure,
    FileValidationResult,
    SchemaComparisonResult,
    ValidationReport,
)


def _partition_prefix(s3_key: str) -> str:
    if "/" not in s3_key:
        return ""
    return s3_key.rsplit("/", 1)[0] + "/"


class ValidationEngine:
    """Orchestrates metadata-driven Bronze validation for a given ingestion run_id."""

    def __init__(
        self,
        manifest_repo: Optional[ManifestRepository] = None,
        s3_storage: Optional[S3Storage] = None,
        config: Optional[ValidationConfig] = None,
        persist_new_schemas: bool = True,
    ):
        self.config = config or ValidationConfig.from_env()
        self.manifest_repo = manifest_repo or ManifestRepository(config=self.config)
        self.s3_storage = s3_storage or S3Storage(config=self.config)
        self.persist_new_schemas = persist_new_schemas

    def validate_ingestion(self, run_id: str) -> ValidationReport:
        """Run all Bronze technical checks for the given ingestion run_id."""
        started_at = datetime.now(timezone.utc).isoformat()
        validation_run_id = str(uuid.uuid4())
        run_failures: List[CheckFailure] = []
        duplicate_registrations: List[Dict[str, object]] = []

        run_record = self.manifest_repo.get_ingestion_run(run_id)
        if run_record is None:
            run_failures.append(
                CheckFailure(
                    check_name="RUN_NOT_FOUND",
                    message=f"Ingestion run '{run_id}' does not exist in ingestion_runs",
                )
            )
            return ValidationReport(
                validation_run_id=validation_run_id,
                run_id=run_id,
                status="FAILED",
                expected_files=0,
                actual_files=0,
                validated_files=0,
                failed_checks=run_failures,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc).isoformat(),
            )

        expected_records = self.manifest_repo.get_expected_files_for_run(run_id)
        if not expected_records:
            run_failures.append(
                CheckFailure(
                    check_name="NO_EXPECTED_FILES",
                    message=f"No files registered in ingestion_run_files for run '{run_id}'",
                )
            )

        if (
            run_record.expected_file_count > 0
            and len(expected_records) != run_record.expected_file_count
        ):
            run_failures.append(
                CheckFailure(
                    check_name="EXPECTED_FILE_COUNT_MISMATCH",
                    message=(
                        f"ingestion_runs.expected_file_count={run_record.expected_file_count} "
                        f"but found {len(expected_records)} record(s) in ingestion_run_files"
                    ),
                )
            )

        # Detect duplicate registrations within this run
        seen_s3_keys: Dict[str, List[int]] = defaultdict(list)
        seen_source_files: Dict[Tuple[str, str, str], List[int]] = defaultdict(list)
        for rec in expected_records:
            if rec.s3_key:
                seen_s3_keys[rec.s3_key].append(rec.run_file_id)
            seen_source_files[(rec.tenant_id, rec.dataset, rec.source_file)].append(
                rec.run_file_id
            )

        duplicate_keys_in_run = {
            key for key, ids in seen_s3_keys.items() if len(ids) > 1
        }
        for key, ids in seen_s3_keys.items():
            if len(ids) > 1:
                duplicate_registrations.append(
                    {
                        "type": "DUPLICATE_RUN_S3_KEY",
                        "s3_key": key,
                        "run_file_ids": ids,
                    }
                )
        for (tenant, dataset, src), ids in seen_source_files.items():
            if len(ids) > 1:
                duplicate_registrations.append(
                    {
                        "type": "DUPLICATE_RUN_SOURCE_FILE",
                        "tenant_id": tenant,
                        "dataset": dataset,
                        "source_file": src,
                        "run_file_ids": ids,
                    }
                )

        dup_manifest_keys = self.manifest_repo.find_duplicate_manifest_s3_keys(
            rec.s3_key for rec in expected_records if rec.s3_key
        )
        for key, manifest_ids in dup_manifest_keys.items():
            duplicate_registrations.append(
                {
                    "type": "DUPLICATE_MANIFEST_S3_KEY",
                    "s3_key": key,
                    "manifest_ids": manifest_ids,
                }
            )

        if duplicate_registrations:
            run_failures.append(
                CheckFailure(
                    check_name="DUPLICATE_MANIFEST_REGISTRATIONS",
                    message=(
                        f"Detected {len(duplicate_registrations)} duplicate/conflicting "
                        "manifest registration(s)"
                    ),
                    details={"duplicates": duplicate_registrations},
                )
            )

        # Partition expected files into ingestion-failed vs. validatable S3 artifacts
        file_results: List[FileValidationResult] = []
        validatable_records: List[ExpectedFileRecord] = []
        for rec in expected_records:
            if (
                rec.outcome == "FAILED"
                or rec.manifest_status != "SUCCESS"
                or not rec.s3_key
            ):
                file_results.append(
                    FileValidationResult(
                        manifest_id=rec.manifest_id,
                        tenant_id=rec.tenant_id,
                        dataset=rec.dataset,
                        s3_key=rec.s3_key,
                        status="FAILED",
                        expected_row_count=rec.row_count,
                        failed_checks=[
                            CheckFailure(
                                check_name="INGESTION_FAILED",
                                message=(
                                    f"Ingestion did not succeed for {rec.tenant_id}/{rec.dataset} "
                                    f"(outcome={rec.outcome}, manifest_status={rec.manifest_status}): "
                                    f"{rec.error_message or 'no error message'}"
                                ),
                            )
                        ],
                    )
                )
            else:
                validatable_records.append(rec)

        # Discover physical S3 objects scoped to partitions touched by this run
        touched_prefixes = {
            _partition_prefix(rec.s3_key)
            for rec in validatable_records
            if rec.s3_key
        }
        discovered_objects = self.s3_storage.list_objects(touched_prefixes)
        expected_key_set = {
            rec.s3_key for rec in validatable_records if rec.s3_key
        }
        known_manifest_keys = self.manifest_repo.get_known_s3_keys_for_prefixes(
            touched_prefixes
        )

        missing_files: List[str] = []
        records_to_inspect: List[Tuple[ExpectedFileRecord, S3ObjectInfo]] = []
        for rec in validatable_records:
            assert rec.s3_key is not None
            obj_info = discovered_objects.get(rec.s3_key)
            if obj_info is None:
                missing_files.append(rec.s3_key)
                file_results.append(
                    FileValidationResult(
                        manifest_id=rec.manifest_id,
                        tenant_id=rec.tenant_id,
                        dataset=rec.dataset,
                        s3_key=rec.s3_key,
                        status="FAILED",
                        expected_row_count=rec.row_count,
                        failed_checks=[
                            CheckFailure(
                                check_name="MISSING_S3_OBJECT",
                                message=f"Expected S3 object missing from storage: {rec.s3_key}",
                            )
                        ],
                    )
                )
            else:
                records_to_inspect.append((rec, obj_info))

        unexpected_files = sorted(
            key
            for key in discovered_objects
            if key not in expected_key_set and key not in known_manifest_keys
        )
        if unexpected_files:
            run_failures.append(
                CheckFailure(
                    check_name="UNEXPECTED_S3_OBJECTS",
                    message=(
                        f"Found {len(unexpected_files)} unexpected object(s) in touched "
                        "Bronze partitions"
                    ),
                    details={"unexpected_files": unexpected_files},
                )
            )

        if missing_files:
            run_failures.append(
                CheckFailure(
                    check_name="MISSING_S3_OBJECTS",
                    message=f"Missing {len(missing_files)} expected S3 object(s)",
                    details={"missing_files": missing_files},
                )
            )

        # Batch-load active schemas for all (tenant_id, dataset) pairs
        active_schemas = self.manifest_repo.get_active_schemas(
            (rec.tenant_id, rec.dataset) for rec, _ in records_to_inspect
        )

        # Bounded parallel per-file inspection with reliable temp-file cleanup
        inspected_results: List[
            Tuple[FileValidationResult, Optional[SchemaComparisonResult]]
        ] = []
        if records_to_inspect:
            with tempfile.TemporaryDirectory(prefix=f"atlas_val_{run_id[:24]}_") as tmp:
                temp_root = Path(tmp)
                max_workers = min(self.config.max_workers, len(records_to_inspect))
                with ThreadPoolExecutor(max_workers=max_workers) as executor:
                    futures = [
                        executor.submit(
                            self._validate_single_file,
                            rec,
                            obj_info,
                            active_schemas.get((rec.tenant_id, rec.dataset)),
                            temp_root,
                        )
                        for rec, obj_info in records_to_inspect
                    ]
                    for future in as_completed(futures):
                        inspected_results.append(future.result())

        # Deterministic ordering and optional schema registry persistence
        inspected_results.sort(
            key=lambda item: (
                item[0].tenant_id,
                item[0].dataset,
                item[0].s3_key or "",
            )
        )
        schemas_to_register: Dict[Tuple[str, str], List[Dict[str, str]]] = {}
        schema_validation_results: List[Dict[str, object]] = []

        for file_res, schema_res in inspected_results:
            if file_res.s3_key and file_res.s3_key in duplicate_keys_in_run:
                file_res.failed_checks.append(
                    CheckFailure(
                        check_name="DUPLICATE_RUN_S3_KEY",
                        message=f"Duplicate run registration for S3 key: {file_res.s3_key}",
                    )
                )
                file_res.status = "FAILED"

            file_results.append(file_res)
            if schema_res is not None:
                schema_validation_results.append(
                    {
                        "tenant_id": file_res.tenant_id,
                        "dataset": file_res.dataset,
                        "s3_key": file_res.s3_key,
                        "status": schema_res.status,
                        "schema_version": schema_res.schema_version,
                        "added_columns": schema_res.added_columns,
                        "removed_columns": schema_res.removed_columns,
                        "type_changes": schema_res.type_changes,
                    }
                )
                if (
                    self.persist_new_schemas
                    and file_res.status == "PASSED"
                    and schema_res.status in {"REGISTERED_NEW", "ADDITIVE_EVOLUTION"}
                ):
                    schemas_to_register[(file_res.tenant_id, file_res.dataset)] = (
                        schema_res.actual_columns
                    )

        for (tenant_id, dataset), columns in sorted(schemas_to_register.items()):
            self.manifest_repo.register_schema_version(
                tenant_id=tenant_id,
                dataset=dataset,
                columns=columns,
            )

        file_results.sort(
            key=lambda item: (item.tenant_id, item.dataset, item.s3_key or "")
        )

        # Dynamic aggregations
        total_rows = 0
        rows_by_tenant: Dict[str, int] = defaultdict(int)
        rows_by_dataset: Dict[str, Dict[str, int]] = defaultdict(
            lambda: defaultdict(int)
        )
        for fr in file_results:
            if fr.actual_row_count is not None:
                total_rows += fr.actual_row_count
                rows_by_tenant[fr.tenant_id] += fr.actual_row_count
                rows_by_dataset[fr.tenant_id][fr.dataset] += fr.actual_row_count

        any_file_failed = any(fr.status != "PASSED" for fr in file_results)
        overall_status = (
            "FAILED"
            if (
                run_failures
                or missing_files
                or unexpected_files
                or duplicate_registrations
                or any_file_failed
            )
            else "PASSED"
        )

        return ValidationReport(
            validation_run_id=validation_run_id,
            run_id=run_id,
            status=overall_status,
            expected_files=len(expected_records),
            actual_files=len(discovered_objects),
            validated_files=len(inspected_results),
            missing_files=missing_files,
            unexpected_files=unexpected_files,
            duplicate_registrations=duplicate_registrations,
            total_rows=total_rows,
            rows_by_tenant=dict(rows_by_tenant),
            rows_by_dataset={t: dict(ds) for t, ds in rows_by_dataset.items()},
            file_results=file_results,
            failed_checks=run_failures,
            schema_validation_results=schema_validation_results,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc).isoformat(),
        )

    def _validate_single_file(
        self,
        rec: ExpectedFileRecord,
        obj_info: S3ObjectInfo,
        registered_schema: Optional[RegisteredSchema],
        temp_root: Path,
    ) -> Tuple[FileValidationResult, Optional[SchemaComparisonResult]]:
        assert rec.s3_key is not None
        failures: List[CheckFailure] = []
        local_path: Optional[Path] = None
        schema_result: Optional[SchemaComparisonResult] = None
        actual_row_count: Optional[int] = None

        try:
            if (
                rec.file_size_bytes is not None
                and obj_info.size != rec.file_size_bytes
            ):
                failures.append(
                    CheckFailure(
                        check_name="OBJECT_SIZE_MISMATCH",
                        message=(
                            f"S3 object size={obj_info.size} does not match "
                            f"manifest file_size_bytes={rec.file_size_bytes}"
                        ),
                        details={
                            "expected_size": rec.file_size_bytes,
                            "actual_size": obj_info.size,
                        },
                    )
                )

            local_path = self.s3_storage.download_to_temp(rec.s3_key, temp_root)

            if (
                self.config.verify_parquet_checksum
                and rec.parquet_checksum is not None
            ):
                actual_parquet_hash = sha256_file(local_path)
                if actual_parquet_hash != rec.parquet_checksum:
                    failures.append(
                        CheckFailure(
                            check_name="PARQUET_CHECKSUM_MISMATCH",
                            message="Downloaded Parquet SHA-256 does not match manifest parquet_checksum",
                            details={
                                "expected_checksum": rec.parquet_checksum,
                                "actual_checksum": actual_parquet_hash,
                            },
                        )
                    )

            policy = self.config.dataset_policies.get(rec.dataset)
            inspection = inspect_parquet(local_path, policy=policy)
            if inspection.readable:
                actual_row_count = inspection.row_count

            failures.extend(
                validate_parquet_metrics(
                    inspection=inspection,
                    expected_row_count=rec.row_count,
                    allow_empty=self.config.allow_empty_datasets,
                    policy=policy,
                )
            )

            failures.extend(
                validate_tenant_and_dataset(
                    expected_tenant=rec.tenant_id,
                    expected_dataset=rec.dataset,
                    s3_key=rec.s3_key,
                    inspection=inspection,
                )
            )

            if inspection.readable:
                schema_result, schema_failures = validate_schema(
                    actual_columns=inspection.columns,
                    registered_schema=registered_schema,
                    config=self.config,
                )
                failures.extend(schema_failures)

        except Exception as exc:
            failures.append(
                CheckFailure(
                    check_name="FILE_VALIDATION_ERROR",
                    message=f"Unexpected error validating '{rec.s3_key}': {exc}",
                )
            )
        finally:
            if local_path is not None and local_path.exists():
                try:
                    local_path.unlink()
                except OSError:
                    pass

        file_status = "FAILED" if failures else "PASSED"
        return (
            FileValidationResult(
                manifest_id=rec.manifest_id,
                tenant_id=rec.tenant_id,
                dataset=rec.dataset,
                s3_key=rec.s3_key,
                status=file_status,
                actual_row_count=actual_row_count,
                expected_row_count=rec.row_count,
                schema_result=schema_result,
                failed_checks=failures,
            ),
            schema_result,
        )


def validate_ingestion(
    run_id: str,
    config: Optional[ValidationConfig] = None,
    manifest_repo: Optional[ManifestRepository] = None,
    s3_storage: Optional[S3Storage] = None,
    persist_report: bool = False,
    attempt_number: int = 1,
) -> ValidationReport:
    """Public entrypoint for validating all Bronze data for an ingestion run_id."""
    resolved_config = config or ValidationConfig.from_env()
    repo = manifest_repo or ManifestRepository(config=resolved_config)
    engine = ValidationEngine(
        manifest_repo=repo,
        s3_storage=s3_storage,
        config=resolved_config,
    )
    report = engine.validate_ingestion(run_id)
    if persist_report and repo.get_ingestion_run(run_id) is not None:
        repo.save_validation_report(report, attempt_number=attempt_number)
    return report
