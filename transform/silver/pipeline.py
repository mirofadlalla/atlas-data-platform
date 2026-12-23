"""End-to-end PySpark Silver transformation and output validation pipeline."""

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
from typing import Any, Dict, List, Optional, Tuple
import uuid

from pyspark.sql import DataFrame, SparkSession

from quality.bronze.manifest_repository import ExpectedFileRecord, ManifestRepository
from quality.bronze.s3_storage import S3Storage
from transform.silver.config import SilverConfig, create_spark_session
from transform.silver.engine import (
    DatasetSpec,
    execution_order,
    failed_parents,
    domain_pack_from_env,
    spec_from_contract,
)
from transform.silver.reader import BronzeReader, verify_dataframe_tenant_isolation
from transform.silver.schema_registry import (
    SilverMetadataRepository,
    SilverSchemaRegistry,
    extract_physical_schema,
)
from transform.silver.schema_resolver import (
    canonical_contract_from_columns,
    passthrough_contract,
    resolve_to_canonical_schema,
)
from transform.silver.transformations import (
    DATASET_EXECUTION_ORDER,
    apply_dataset_transformation,
)
from transform.silver.writer import SilverWriter


class SilverPipelineError(RuntimeError):
    """Raised when Silver transformation or output validation fails."""


@dataclass
class SilverDatasetSummary:
    """Per-(tenant_id, dataset) Silver processing summary."""

    tenant_id: str
    dataset: str
    status: str  # SUCCESS | SKIPPED | FAILED
    schema_version: Optional[int] = None
    schema_evolution_status: Optional[str] = None
    input_rows: int = 0
    accepted_rows: int = 0
    rejected_rows: int = 0
    deduplicated_rows: int = 0
    cleaned_rows: int = 0
    rule_rejection_counts: Dict[str, int] = field(default_factory=dict)
    soft_rule_counts: Dict[str, int] = field(default_factory=dict)
    silver_s3_prefix: Optional[str] = None
    quarantine_s3_prefix: Optional[str] = None
    error_message: Optional[str] = None


@dataclass
class SilverRunReport:
    """Run-level summary returned by SilverPipeline.run."""

    silver_run_id: str
    ingestion_run_id: str
    attempt_number: int
    transformation_version: str
    status: str  # SUCCESS | PARTIAL_FAILURE | FAILED
    total_input_rows: int = 0
    total_accepted_rows: int = 0
    total_rejected_rows: int = 0
    total_deduplicated_rows: int = 0
    total_cleaned_rows: int = 0
    dataset_summaries: List[SilverDatasetSummary] = field(default_factory=list)
    started_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    finished_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "silver_run_id": self.silver_run_id,
            "ingestion_run_id": self.ingestion_run_id,
            "attempt_number": self.attempt_number,
            "transformation_version": self.transformation_version,
            "status": self.status,
            "total_input_rows": self.total_input_rows,
            "total_accepted_rows": self.total_accepted_rows,
            "total_rejected_rows": self.total_rejected_rows,
            "total_deduplicated_rows": self.total_deduplicated_rows,
            "total_cleaned_rows": self.total_cleaned_rows,
            "dataset_summaries": [asdict(s) for s in self.dataset_summaries],
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


def _ordered_datasets_for_tenant(dataset_names: List[str]) -> List[str]:
    rank = {name: idx for idx, name in enumerate(DATASET_EXECUTION_ORDER)}
    return sorted(dataset_names, key=lambda d: (rank.get(d, len(rank)), d))


class SilverPipeline:
    """Coordinates metadata-driven Bronze-to-Silver PySpark transformations."""

    def __init__(
        self,
        config: Optional[SilverConfig] = None,
        manifest_repo: Optional[ManifestRepository] = None,
        silver_repo: Optional[SilverMetadataRepository] = None,
        s3_storage: Optional[S3Storage] = None,
        spark: Optional[SparkSession] = None,
        rule_specs: Optional[Dict[str, DatasetSpec]] = None,
        contract_provider=None,
        legacy_transformations: Optional[bool] = None,
        require_contract: bool = False,
    ):
        """``rule_specs``: domain-pack specs by dataset. Packs are opt-in: by default none is
        loaded; set ATLAS_DOMAIN_PACK to a pack name or YAML path to enable one.
        ``legacy_transformations``: run the original hand-written, name-keyed transformations
        (default: ATLAS_SILVER_ENGINE=legacy).
        ``contract_provider``: optional ``(tenant_id, dataset) -> approved contract dict | None``;
        a contract adds typing and learned rules, and defines rules for datasets with no pack.
        ``require_contract``: a dataset with neither an approved contract nor a pack is not processed
        (reported as SKIPPED_NO_CONTRACT) instead of getting generic standardization."""
        self.config = config or SilverConfig.from_env()
        if legacy_transformations is None:
            legacy_transformations = os.getenv("ATLAS_SILVER_ENGINE", "engine").lower() == "legacy"
        self.legacy_transformations = legacy_transformations
        self.require_contract = require_contract
        if rule_specs is not None:
            self.pack_specs = rule_specs
        elif self.legacy_transformations:
            self.pack_specs = {}
        else:
            self.pack_specs = domain_pack_from_env()
        self.contract_provider = contract_provider
        self._spec_cache: Dict[Tuple[str, str], Tuple[Optional[DatasetSpec], Optional[Dict[str, Any]]]] = {}
        val_cfg = self.config.to_validation_config()
        self.manifest_repo = manifest_repo or ManifestRepository(config=val_cfg)
        self.silver_repo = silver_repo or SilverMetadataRepository(
            manifest_repo=self.manifest_repo,
            config=self.config,
        )
        self.s3_storage = s3_storage or S3Storage(config=val_cfg)
        self.schema_registry = SilverSchemaRegistry(self.manifest_repo)
        self.reader = BronzeReader(self.s3_storage, config=self.config)
        self.writer = SilverWriter(self.s3_storage, config=self.config)
        self._external_spark = spark

    def _spec_and_contract(self, tenant_id: str, dataset: str):
        """Spec (pack and/or contract) and the approved contract for one tenant dataset, cached per run."""
        key = (tenant_id, dataset)
        if key not in self._spec_cache:
            pack = self.pack_specs.get(dataset)
            contract = self.contract_provider(tenant_id, dataset) if self.contract_provider else None
            spec = spec_from_contract(contract, pack) if contract is not None else pack
            self._spec_cache[key] = (spec, contract)
        return self._spec_cache[key]

    def _effective_transformation_version(self, contract: Optional[Dict[str, Any]]) -> str:
        """Transformation version plus the contract hash, so a new contract re-runs the dataset."""
        base = self.config.transformation_version
        if contract is not None and contract.get("contract_hash"):
            return f"{base}+c{contract['contract_hash'][:8]}"
        return base

    def _get_spark(self) -> Tuple[SparkSession, bool]:
        if self._external_spark is not None:
            return self._external_spark, False
        return create_spark_session(self.config), True

    def run(
        self,
        ingestion_run_id: str,
        attempt_number: int = 1,
        tenant_filter: Optional[str] = None,
        force: bool = False,
    ) -> SilverRunReport:
        """Execute Silver transformations for a Bronze-validated ingestion_run_id."""
        started_at = datetime.now(timezone.utc).isoformat()
        self.silver_repo.verify_bronze_gate_passed(ingestion_run_id)
        grouped_inputs = self.silver_repo.get_validated_bronze_files(
            ingestion_run_id=ingestion_run_id,
            tenant_filter=tenant_filter,
        )
        if not grouped_inputs:
            raise SilverPipelineError(
                f"No validated Bronze inputs found for run '{ingestion_run_id}'"
            )

        silver_run_id = self.silver_repo.start_silver_run(
            silver_run_id=str(uuid.uuid4()),
            ingestion_run_id=ingestion_run_id,
            attempt_number=attempt_number,
            transformation_version=self.config.transformation_version,
        )

        # Group datasets strictly per tenant so cross-tenant data never mixes
        tenants_map: Dict[str, Dict[str, List[ExpectedFileRecord]]] = {}
        for (tenant_id, dataset), recs in grouped_inputs.items():
            tenants_map.setdefault(tenant_id, {})[dataset] = recs

        summaries: List[SilverDatasetSummary] = []
        self._spec_cache = {}
        spark, owns_spark = self._get_spark()
        try:
            with tempfile.TemporaryDirectory(prefix="atlas_silver_") as tmp:
                temp_root = Path(tmp)
                for tenant_id in sorted(tenants_map.keys()):
                    tenant_datasets = tenants_map[tenant_id]
                    tenant_refs: Dict[str, DataFrame] = {}
                    tenant_failed = False
                    failed_datasets: set = set()
                    tenant_specs = {
                        d: self._spec_and_contract(tenant_id, d)[0]
                        for d in tenant_datasets
                        if self._spec_and_contract(tenant_id, d)[0] is not None
                    }

                    for dataset in execution_order(list(tenant_datasets.keys()), tenant_specs):
                        records = tenant_datasets[dataset]
                        snapshot_id = self.silver_repo.resolve_snapshot_id(tenant_id, dataset, records)
                        if self.require_contract and not self.legacy_transformations and dataset not in tenant_specs:
                            # No approved contract and no pack: nothing defines this dataset's schema or rules.
                            # (Not recorded as a Silver output row: the DB only allows SUCCESS/SKIPPED/FAILED.)
                            summaries.append(
                                SilverDatasetSummary(
                                    tenant_id=tenant_id,
                                    dataset=dataset,
                                    status="SKIPPED_NO_CONTRACT",
                                    error_message=(
                                        f"No approved contract for '{tenant_id}/{dataset}' and no domain pack "
                                        "defines it; approve its contract to process it."
                                    ),
                                )
                            )
                            continue
                        blocked_by = failed_parents(dataset, tenant_specs, failed_datasets)
                        legacy_block = (
                            self.legacy_transformations
                            and tenant_failed
                            and dataset not in tenant_specs
                            and dataset in {"orders", "order_items", "returns"}
                        )
                        if blocked_by or legacy_block:
                            # A failed parent prevents safe FK validation; only its children are held
                            failed_datasets.add(dataset)
                            msg = (
                                f"Skipped due to upstream parent dataset failure in tenant '{tenant_id}'"
                                + (f" ({', '.join(blocked_by)})" if blocked_by else "")
                            )
                            self.silver_repo.record_dataset_output(
                                silver_run_id=silver_run_id,
                                snapshot_id=snapshot_id,
                                tenant_id=tenant_id,
                                dataset=dataset,
                                schema_version=None,
                                canonical_version=self.config.canonical_version,
                                transformation_version=self.config.transformation_version,
                                input_checksums=[r.checksum for r in records],
                                silver_s3_prefix=None,
                                quarantine_s3_prefix=None,
                                manifest_s3_key=None,
                                input_rows=0,
                                accepted_rows=0,
                                rejected_rows=0,
                                deduplicated_rows=0,
                                cleaned_rows=0,
                                rule_rejection_counts={},
                                status="FAILED",
                                error_message=msg,
                            )
                            summaries.append(
                                SilverDatasetSummary(
                                    tenant_id=tenant_id,
                                    dataset=dataset,
                                    status="FAILED",
                                    error_message=msg,
                                )
                            )
                            continue

                        try:
                            summary, silver_df = self._process_single_dataset(
                                spark=spark,
                                silver_run_id=silver_run_id,
                                ingestion_run_id=ingestion_run_id,
                                tenant_id=tenant_id,
                                dataset=dataset,
                                records=records,
                                tenant_refs=tenant_refs,
                                temp_root=temp_root,
                                force=force,
                                snapshot_id=snapshot_id,
                            )
                            summaries.append(summary)
                            if silver_df is not None:
                                tenant_refs[dataset] = silver_df
                        except Exception as exc:
                            tenant_failed = True
                            failed_datasets.add(dataset)
                            err = str(exc)[:4000]
                            self.silver_repo.record_dataset_output(
                                silver_run_id=silver_run_id,
                                snapshot_id=snapshot_id,
                                tenant_id=tenant_id,
                                dataset=dataset,
                                schema_version=None,
                                canonical_version=self.config.canonical_version,
                                transformation_version=self.config.transformation_version,
                                input_checksums=[r.checksum for r in records],
                                silver_s3_prefix=None,
                                quarantine_s3_prefix=None,
                                manifest_s3_key=None,
                                input_rows=0,
                                accepted_rows=0,
                                rejected_rows=0,
                                deduplicated_rows=0,
                                cleaned_rows=0,
                                rule_rejection_counts={},
                                status="FAILED",
                                error_message=err,
                            )
                            summaries.append(
                                SilverDatasetSummary(
                                    tenant_id=tenant_id,
                                    dataset=dataset,
                                    status="FAILED",
                                    error_message=err,
                                )
                            )
                            if self.config.fail_fast_on_tenant_error:
                                raise
        finally:
            if owns_spark:
                spark.stop()

        total_in = sum(s.input_rows for s in summaries)
        total_acc = sum(s.accepted_rows for s in summaries)
        total_rej = sum(s.rejected_rows for s in summaries)
        total_dedup = sum(s.deduplicated_rows for s in summaries)
        total_clean = sum(s.cleaned_rows for s in summaries)

        failures = [s for s in summaries if s.status == "FAILED"]
        successes = [s for s in summaries if s.status in {"SUCCESS", "SKIPPED"}]
        no_contract = [s for s in summaries if s.status == "SKIPPED_NO_CONTRACT"]
        if failures and successes:
            run_status = "PARTIAL_FAILURE"
        elif failures:
            run_status = "FAILED"
        elif no_contract and not successes:
            run_status = "FAILED"   # nothing was processed: surface it instead of an empty "success"
        else:
            run_status = "SUCCESS"

        if failures:
            error_summary = f"{len(failures)} dataset(s) failed during Silver processing"
        elif run_status == "FAILED":
            error_summary = (
                f"{len(no_contract)} dataset(s) have no approved contract and no domain pack; "
                "approve their contracts to process them"
            )
        else:
            error_summary = None
        finished_at = datetime.now(timezone.utc).isoformat()
        report = SilverRunReport(
            silver_run_id=silver_run_id,
            ingestion_run_id=ingestion_run_id,
            attempt_number=attempt_number,
            transformation_version=self.config.transformation_version,
            status=run_status,
            total_input_rows=total_in,
            total_accepted_rows=total_acc,
            total_rejected_rows=total_rej,
            total_deduplicated_rows=total_dedup,
            total_cleaned_rows=total_clean,
            dataset_summaries=summaries,
            started_at=started_at,
            finished_at=finished_at,
        )

        self.silver_repo.finish_silver_run(
            silver_run_id=silver_run_id,
            status=run_status,
            total_input_rows=total_in,
            total_accepted_rows=total_acc,
            total_rejected_rows=total_rej,
            total_deduplicated_rows=total_dedup,
            total_cleaned_rows=total_clean,
            summary_json=report.to_dict(),
            error_message=error_summary,
        )

        if run_status != "SUCCESS":
            raise SilverPipelineError(
                f"Silver pipeline finished with status={run_status}: {error_summary}"
            )
        return report

    def _process_single_dataset(
        self,
        spark: SparkSession,
        silver_run_id: str,
        ingestion_run_id: str,
        tenant_id: str,
        dataset: str,
        records: List[ExpectedFileRecord],
        tenant_refs: Dict[str, DataFrame],
        temp_root: Path,
        force: bool,
        snapshot_id: Optional[str] = None,
    ) -> Tuple[SilverDatasetSummary, Optional[DataFrame]]:
        input_checksums = sorted(r.checksum for r in records)
        spec, contract_doc = self._spec_and_contract(tenant_id, dataset)
        transformation_version = self._effective_transformation_version(contract_doc)
        active_schemas = self.manifest_repo.get_active_schemas([(tenant_id, dataset)])
        active_schema = active_schemas.get((tenant_id, dataset))

        if not force and active_schema is not None:
            # Silver keeps ONE published version per dataset (the writer replaces the prefix in place), so the
            # only output that matches what is on S3 is the latest one. An older snapshot's output record must
            # never be reused: its files are gone. The snapshot id is recorded so readers can tell whether the
            # published data is the dataset's current snapshot.
            prev = self.silver_repo.get_previous_successful_output(tenant_id, dataset)
            if (
                prev is not None
                and prev["input_checksums"] == input_checksums
                and prev["schema_version"] == active_schema.schema_version
                and prev["transformation_version"] == transformation_version
                and prev["canonical_version"] == self.config.canonical_version
                and prev["manifest_s3_key"]
                and prev["manifest_s3_key"]
                in self.s3_storage.list_objects([prev["silver_s3_prefix"]])
            ):
                # Re-load existing Silver dataset for downstream child FK checks without rewriting S3
                existing_df = self._load_published_silver_df(
                    spark=spark,
                    silver_prefix=prev["silver_s3_prefix"],
                    temp_root=temp_root / "reuse_silver" / tenant_id / dataset,
                )
                self.silver_repo.record_dataset_output(
                    silver_run_id=silver_run_id,
                    snapshot_id=snapshot_id,
                    tenant_id=tenant_id,
                    dataset=dataset,
                    schema_version=prev["schema_version"],
                    canonical_version=prev["canonical_version"],
                    transformation_version=prev["transformation_version"],
                    input_checksums=input_checksums,
                    silver_s3_prefix=prev["silver_s3_prefix"],
                    quarantine_s3_prefix=prev["quarantine_s3_prefix"],
                    manifest_s3_key=prev["manifest_s3_key"],
                    input_rows=prev["input_rows"],
                    accepted_rows=prev["accepted_rows"],
                    rejected_rows=prev["rejected_rows"],
                    deduplicated_rows=prev["deduplicated_rows"],
                    cleaned_rows=prev["cleaned_rows"],
                    rule_rejection_counts=prev["rule_rejection_counts"],
                    status="SKIPPED",
                )
                return (
                    SilverDatasetSummary(
                        tenant_id=tenant_id,
                        dataset=dataset,
                        status="SKIPPED",
                        schema_version=prev["schema_version"],
                        schema_evolution_status="UNCHANGED",
                        input_rows=prev["input_rows"],
                        accepted_rows=prev["accepted_rows"],
                        rejected_rows=prev["rejected_rows"],
                        deduplicated_rows=prev["deduplicated_rows"],
                        cleaned_rows=prev["cleaned_rows"],
                        rule_rejection_counts=prev["rule_rejection_counts"],
                        silver_s3_prefix=prev["silver_s3_prefix"],
                        quarantine_s3_prefix=prev["quarantine_s3_prefix"],
                    ),
                    existing_df,
                )

        bronze_df = self.reader.read_dataset(
            spark=spark,
            tenant_id=tenant_id,
            dataset=dataset,
            records=records,
            temp_root=temp_root / "bronze_stage",
        )
        physical_cols = extract_physical_schema(bronze_df)
        # The schema comes from an opted-in pack's typed columns; otherwise nothing is imposed here
        # (an approved contract is applied by the engine with safe casts that quarantine bad values).
        contract = (
            canonical_contract_from_columns(dataset, spec.columns)
            if spec is not None and spec.columns
            else passthrough_contract(dataset)
        )
        evolution_report = self.schema_registry.reconcile_schema(
            tenant_id=tenant_id,
            dataset=dataset,
            physical_columns=physical_cols,
            required_columns=contract.required_column_names,
            register_changes=True,
        )
        resolved = resolve_to_canonical_schema(
            df=bronze_df,
            dataset=dataset,
            evolution_report=evolution_report,
            contract=contract,
        )

        result = apply_dataset_transformation(
            dataset=dataset,
            df=resolved.df,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=evolution_report.schema_version,
            reference_dfs=tenant_refs,
            spec=spec,
            contract=contract_doc,
            legacy=self.legacy_transformations,
        )

        if result.input_rows != result.accepted_rows + result.rejected_rows:
            raise SilverPipelineError(
                f"Row accounting mismatch for {tenant_id}/{dataset}: "
                f"input={result.input_rows} != accepted={result.accepted_rows} + rejected={result.rejected_rows}"
            )
        if result.cleaned_rows != result.accepted_rows - result.deduplicated_rows:
            raise SilverPipelineError(
                f"Deduplication accounting mismatch for {tenant_id}/{dataset}: "
                f"cleaned={result.cleaned_rows} != accepted={result.accepted_rows} - dedup={result.deduplicated_rows}"
            )

        published = self.writer.publish_dataset(
            spark=spark,
            tenant_id=tenant_id,
            dataset=dataset,
            silver_df=result.cleaned_df,
            quarantine_df=result.quarantine_df,
            cleaned_rows=result.cleaned_rows,
            rejected_rows=result.rejected_rows,
            metadata={
                "ingestion_run_id": ingestion_run_id,
                "silver_run_id": silver_run_id,
                "tenant_id": tenant_id,
                "dataset": dataset,
                "schema_version": evolution_report.schema_version,
                "schema_hash": evolution_report.schema_hash,
                "canonical_version": self.config.canonical_version,
                "transformation_version": transformation_version,
                "input_checksums": input_checksums,
                "input_rows": result.input_rows,
                "accepted_rows": result.accepted_rows,
                "rejected_rows": result.rejected_rows,
                "deduplicated_rows": result.deduplicated_rows,
                "cleaned_rows": result.cleaned_rows,
                "soft_rule_counts": result.soft_rule_counts,
            },
            temp_root=temp_root,
        )

        self.silver_repo.record_dataset_output(
            silver_run_id=silver_run_id,
            snapshot_id=snapshot_id,
            tenant_id=tenant_id,
            dataset=dataset,
            schema_version=evolution_report.schema_version,
            canonical_version=self.config.canonical_version,
            transformation_version=transformation_version,
            input_checksums=input_checksums,
            silver_s3_prefix=published.silver_s3_prefix,
            quarantine_s3_prefix=published.quarantine_s3_prefix,
            manifest_s3_key=published.manifest_s3_key,
            input_rows=result.input_rows,
            accepted_rows=result.accepted_rows,
            rejected_rows=result.rejected_rows,
            deduplicated_rows=result.deduplicated_rows,
            cleaned_rows=result.cleaned_rows,
            rule_rejection_counts=result.rule_rejection_counts,
            status="SUCCESS",
        )

        # Use materialized staged Silver Parquet for downstream FK checks so child datasets avoid recomputing parents
        next_ref_df = (
            spark.read.parquet(str(published.silver_stage_dir))
            if published.silver_stage_dir is not None and result.cleaned_rows > 0
            else result.cleaned_df
        )

        return (
            SilverDatasetSummary(
                tenant_id=tenant_id,
                dataset=dataset,
                status="SUCCESS",
                schema_version=evolution_report.schema_version,
                schema_evolution_status=evolution_report.status,
                input_rows=result.input_rows,
                accepted_rows=result.accepted_rows,
                rejected_rows=result.rejected_rows,
                deduplicated_rows=result.deduplicated_rows,
                cleaned_rows=result.cleaned_rows,
                rule_rejection_counts=result.rule_rejection_counts,
                soft_rule_counts=result.soft_rule_counts,
                silver_s3_prefix=published.silver_s3_prefix,
                quarantine_s3_prefix=published.quarantine_s3_prefix,
            ),
            next_ref_df,
        )

    def _load_published_silver_df(
        self,
        spark: SparkSession,
        silver_prefix: str,
        temp_root: Path,
    ) -> Optional[DataFrame]:
        objs = self.s3_storage.list_objects([silver_prefix])
        parquet_keys = sorted(k for k in objs if k.endswith(".parquet"))
        if not parquet_keys:
            return None
        local_paths = [
            str(self.s3_storage.download_to_temp(k, temp_root)) for k in parquet_keys
        ]
        return spark.read.parquet(*local_paths)

    def validate_silver_run(self, ingestion_run_id: str) -> Dict[str, Any]:
        """Verify Silver outputs in PostgreSQL and S3 for integrity, row accounting, and isolation."""
        silver_run = self.silver_repo.get_latest_silver_run(ingestion_run_id)
        if not silver_run:
            raise SilverPipelineError(
                f"No Silver processing run found for ingestion_run_id='{ingestion_run_id}'"
            )
        if silver_run["status"] != "SUCCESS":
            raise SilverPipelineError(
                f"Silver run status is '{silver_run['status']}' (expected 'SUCCESS'): "
                f"{silver_run.get('error_message')}"
            )

        outputs = self.silver_repo.get_silver_outputs_for_run(silver_run["silver_run_id"])
        if not outputs:
            raise SilverPipelineError(
                f"Silver run '{silver_run['silver_run_id']}' recorded 0 dataset outputs"
            )

        spark, owns_spark = self._get_spark()
        verified_count = 0
        try:
            with tempfile.TemporaryDirectory(prefix="atlas_silver_val_") as tmp:
                temp_root = Path(tmp)
                for out in outputs:
                    if out["status"] not in {"SUCCESS", "SKIPPED"}:
                        raise SilverPipelineError(
                            f"Dataset {out['tenant_id']}/{out['dataset']} has status={out['status']}"
                        )
                    if out["input_rows"] != out["accepted_rows"] + out["rejected_rows"]:
                        raise SilverPipelineError(
                            f"Row accounting invalid for {out['tenant_id']}/{out['dataset']}"
                        )
                    if out["cleaned_rows"] != out["accepted_rows"] - out["deduplicated_rows"]:
                        raise SilverPipelineError(
                            f"Deduplication accounting invalid for {out['tenant_id']}/{out['dataset']}"
                        )

                    silver_prefix = out["silver_s3_prefix"]
                    silver_objs = self.s3_storage.list_objects([silver_prefix])
                    if not out["manifest_s3_key"] or out["manifest_s3_key"] not in silver_objs:
                        raise SilverPipelineError(
                            f"Missing Silver _manifest.json at {out['manifest_s3_key']}"
                        )
                    silver_parquets = sorted(
                        k for k in silver_objs if k.endswith(".parquet")
                    )
                    if out["cleaned_rows"] > 0 and not silver_parquets:
                        raise SilverPipelineError(
                            f"Missing Silver Parquet files under {silver_prefix}"
                        )
                    if silver_parquets:
                        dl_paths = [
                            str(self.s3_storage.download_to_temp(k, temp_root / "silver"))
                            for k in silver_parquets
                        ]
                        sdf = spark.read.parquet(*dl_paths)
                        actual_rows = verify_dataframe_tenant_isolation(
                            sdf,
                            expected_tenant=out["tenant_id"],
                            expected_dataset=out["dataset"],
                            stage="silver_validation",
                        )
                        if actual_rows != out["cleaned_rows"]:
                            raise SilverPipelineError(
                                f"Silver S3 row count={actual_rows} != expected={out['cleaned_rows']} "
                                f"for {out['tenant_id']}/{out['dataset']}"
                            )

                    if out["rejected_rows"] > 0:
                        q_prefix = out["quarantine_s3_prefix"]
                        q_objs = self.s3_storage.list_objects([q_prefix]) if q_prefix else {}
                        q_parquets = sorted(k for k in q_objs if k.endswith(".parquet"))
                        if not q_parquets:
                            raise SilverPipelineError(
                                f"Expected {out['rejected_rows']} quarantine rows but no Parquet files under {q_prefix}"
                            )
                        q_paths = [
                            str(self.s3_storage.download_to_temp(k, temp_root / "quarantine"))
                            for k in q_parquets
                        ]
                        qdf = spark.read.parquet(*q_paths)
                        actual_q = verify_dataframe_tenant_isolation(
                            qdf,
                            expected_tenant=out["tenant_id"],
                            expected_dataset=out["dataset"],
                            stage="quarantine_validation",
                        )
                        if actual_q != out["rejected_rows"]:
                            raise SilverPipelineError(
                                f"Quarantine S3 row count={actual_q} != expected={out['rejected_rows']} "
                                f"for {out['tenant_id']}/{out['dataset']}"
                            )

                    verified_count += 1
        finally:
            if owns_spark:
                spark.stop()

        return {
            "silver_run_id": silver_run["silver_run_id"],
            "ingestion_run_id": ingestion_run_id,
            "verified_datasets": verified_count,
            "total_input_rows": silver_run["total_input_rows"],
            "total_accepted_rows": silver_run["total_accepted_rows"],
            "total_rejected_rows": silver_run["total_rejected_rows"],
            "total_deduplicated_rows": silver_run["total_deduplicated_rows"],
            "total_cleaned_rows": silver_run["total_cleaned_rows"],
            "status": "PASSED",
        }
