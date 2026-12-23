"""Shared Spark session and in-memory metadata/S3 doubles for Silver tests."""

from datetime import datetime, timezone
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import SparkSession

from fakes import InMemoryManifestRepository, LocalFakeS3Storage
from quality.bronze.s3_storage import sha256_file
from transform.silver.config import SilverConfig


_SHARED_SPARK: Optional[SparkSession] = None


def get_test_spark() -> SparkSession:
    """Return a fast reusable local SparkSession for Silver unit tests."""
    global _SHARED_SPARK
    if _SHARED_SPARK is None:
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        _SHARED_SPARK = (
            SparkSession.builder.appName("AtlasSilverTests")
            .master("local[2]")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    return _SHARED_SPARK


class InMemorySilverMetadataRepository:
    """In-memory SilverMetadataRepository double for fast isolated pipeline tests."""

    def __init__(self, manifest_repo: InMemoryManifestRepository):
        self.manifest_repo = manifest_repo
        self.silver_runs: Dict[Tuple[str, int], Dict[str, Any]] = {}
        self.dataset_outputs: Dict[Tuple[str, str, str], Dict[str, Any]] = {}

    def verify_bronze_gate_passed(self, ingestion_run_id: str) -> Dict[str, Any]:
        latest = self.manifest_repo.get_latest_validation_status(ingestion_run_id)
        if not latest:
            raise RuntimeError(f"No Bronze validation run found for '{ingestion_run_id}'")
        if latest["status"] != "PASSED":
            raise RuntimeError(f"Bronze validation status={latest['status']}")
        return latest

    def get_validated_bronze_files(
        self,
        ingestion_run_id: str,
        tenant_filter: Optional[str] = None,
    ):
        records = self.manifest_repo.get_expected_files_for_run(ingestion_run_id)
        grouped = {}
        for rec in records:
            if tenant_filter and rec.tenant_id != tenant_filter:
                continue
            if rec.outcome not in {"SUCCESS", "SKIPPED"} or rec.manifest_status != "SUCCESS":
                raise RuntimeError(f"Invalid manifest record for {rec.tenant_id}/{rec.dataset}")
            grouped.setdefault((rec.tenant_id, rec.dataset), []).append(rec)
        return grouped

    def resolve_snapshot_id(self, tenant_id: str, dataset: str, records) -> Optional[str]:
        """In memory a snapshot id is simply the fingerprint of its checksums."""
        from ingestion.identity import fingerprint_checksums

        return fingerprint_checksums(r.checksum for r in records)

    def get_previous_successful_output(
        self, tenant_id: str, dataset: str
    ) -> Optional[Dict[str, Any]]:
        matches = [
            v
            for (_, t, d), v in self.dataset_outputs.items()
            if t == tenant_id and d == dataset and v["status"] == "SUCCESS"
        ]
        return matches[-1] if matches else None

    def start_silver_run(
        self,
        silver_run_id: str,
        ingestion_run_id: str,
        attempt_number: int,
        transformation_version: str,
    ) -> str:
        existing = self.silver_runs.get((ingestion_run_id, attempt_number))
        assigned_id = existing["silver_run_id"] if existing else silver_run_id
        self.silver_runs[(ingestion_run_id, attempt_number)] = {
            "silver_run_id": assigned_id,
            "ingestion_run_id": ingestion_run_id,
            "attempt_number": attempt_number,
            "transformation_version": transformation_version,
            "status": "RUNNING",
            "total_input_rows": 0,
            "total_accepted_rows": 0,
            "total_rejected_rows": 0,
            "total_deduplicated_rows": 0,
            "total_cleaned_rows": 0,
            "summary_json": {},
            "error_message": None,
        }
        return assigned_id

    def record_dataset_output(
        self,
        silver_run_id: str,
        tenant_id: str,
        dataset: str,
        schema_version: Optional[int],
        canonical_version: str,
        transformation_version: str,
        input_checksums: Sequence[str],
        silver_s3_prefix: Optional[str],
        quarantine_s3_prefix: Optional[str],
        manifest_s3_key: Optional[str],
        input_rows: int,
        accepted_rows: int,
        rejected_rows: int,
        deduplicated_rows: int,
        cleaned_rows: int,
        rule_rejection_counts: Dict[str, int],
        status: str,
        error_message: Optional[str] = None,
        snapshot_id: Optional[str] = None,
    ) -> None:
        self.dataset_outputs[(silver_run_id, tenant_id, dataset)] = {
            "snapshot_id": snapshot_id,
            "tenant_id": tenant_id,
            "dataset": dataset,
            "schema_version": schema_version,
            "canonical_version": canonical_version,
            "transformation_version": transformation_version,
            "input_checksums": sorted(input_checksums),
            "silver_s3_prefix": silver_s3_prefix,
            "quarantine_s3_prefix": quarantine_s3_prefix,
            "manifest_s3_key": manifest_s3_key,
            "input_rows": input_rows,
            "accepted_rows": accepted_rows,
            "rejected_rows": rejected_rows,
            "deduplicated_rows": deduplicated_rows,
            "cleaned_rows": cleaned_rows,
            "rule_rejection_counts": dict(rule_rejection_counts),
            "status": status,
            "error_message": error_message,
        }

    def finish_silver_run(
        self,
        silver_run_id: str,
        status: str,
        total_input_rows: int,
        total_accepted_rows: int,
        total_rejected_rows: int,
        total_deduplicated_rows: int,
        total_cleaned_rows: int,
        summary_json: Dict[str, Any],
        error_message: Optional[str] = None,
    ) -> None:
        for run in self.silver_runs.values():
            if run["silver_run_id"] == silver_run_id:
                run.update(
                    {
                        "status": status,
                        "total_input_rows": total_input_rows,
                        "total_accepted_rows": total_accepted_rows,
                        "total_rejected_rows": total_rejected_rows,
                        "total_deduplicated_rows": total_deduplicated_rows,
                        "total_cleaned_rows": total_cleaned_rows,
                        "summary_json": summary_json,
                        "error_message": error_message,
                    }
                )

    def get_latest_silver_run(self, ingestion_run_id: str) -> Optional[Dict[str, Any]]:
        matches = [v for (r_id, _), v in self.silver_runs.items() if r_id == ingestion_run_id]
        if not matches:
            return None
        matches.sort(key=lambda item: item["attempt_number"], reverse=True)
        return matches[0]

    def get_silver_outputs_for_run(self, silver_run_id: str) -> List[Dict[str, Any]]:
        return sorted(
            [v for (s_id, _, _), v in self.dataset_outputs.items() if s_id == silver_run_id],
            key=lambda item: (item["tenant_id"], item["dataset"]),
        )


ECOMMERCE_PACK_PATH = Path(__file__).resolve().parent.parent / "examples" / "ecommerce" / "packs" / "ecommerce.yaml"


def ecommerce_pack():
    """The optional e-commerce domain pack. Tests that exercise its rules must enable it explicitly."""
    from transform.silver.engine.spec import load_pack

    return load_pack(str(ECOMMERCE_PACK_PATH))


def ecommerce_canonical(dataset: str):
    """The typed schema the e-commerce pack declares for ``dataset`` (what the old built-in table held)."""
    from transform.silver.schema_resolver import canonical_contract_from_columns

    return canonical_contract_from_columns(dataset, ecommerce_pack()[dataset].columns)


class BaseSilverTestCase(unittest.TestCase):
    """Base fixture providing SparkSession, temp S3 double, and manifest doubles."""

    @classmethod
    def setUpClass(cls):
        cls.spark = get_test_spark()

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.s3_root = self.tmp_dir / "s3"
        self.staging = self.tmp_dir / "stage"
        self.config = SilverConfig(spark_s3_mode="staged")
        self.manifest_repo = InMemoryManifestRepository()
        self.silver_repo = InMemorySilverMetadataRepository(self.manifest_repo)
        self.s3 = LocalFakeS3Storage(
            self.s3_root,
            config=self.config.to_validation_config(),
        )

    def tearDown(self):
        self._tmp.cleanup()

    def mark_bronze_passed(self, run_id: str) -> None:
        self.manifest_repo.validation_runs[(run_id, 1)] = {
            "validation_run_id": f"val-{run_id}",
            "run_id": run_id,
            "attempt_number": 1,
            "status": "PASSED",
            "expected_files": 1,
            "actual_files": 1,
            "missing_files_count": 0,
            "unexpected_files_count": 0,
            "failed_checks_count": 0,
            "total_rows": 1,
        }

    def publish_bronze_df(
        self,
        run_id: str,
        tenant_id: str,
        dataset: str,
        df,
        s3_key: Optional[str] = None,
        checksum: Optional[str] = None,
    ) -> str:
        key = (
            s3_key
            or f"bronze/tenant_id={tenant_id}/dataset={dataset}/ingestion_date=2026-12-02/{dataset}.parquet"
        )
        out_dir = self.staging / tenant_id / dataset / Path(key).stem
        df.coalesce(1).write.mode("overwrite").parquet(str(out_dir))
        part_file = sorted(out_dir.glob("*.parquet"))[0]
        obj = self.s3.put_file(key, part_file)
        pq_hash = sha256_file(part_file)
        if run_id not in self.manifest_repo.runs:
            self.manifest_repo.add_run(run_id, status="SUCCESS", expected_file_count=0)
        self.manifest_repo.add_expected_file(
            run_id=run_id,
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=f"{dataset}.csv",
            checksum=checksum or pq_hash,
            outcome="SUCCESS",
            manifest_status="SUCCESS",
            s3_key=key,
            row_count=df.count(),
            file_size_bytes=obj.size,
            parquet_checksum=pq_hash,
        )
        return key
