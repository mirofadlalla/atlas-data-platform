"""Safe stage-and-publish Parquet writer for Silver and Quarantine outputs."""

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
import uuid

from pyspark.sql import DataFrame, SparkSession

from quality.bronze.s3_storage import S3Storage
from transform.silver.config import SilverConfig
from transform.silver.reader import verify_dataframe_tenant_isolation


@dataclass(frozen=True)
class PublishedDatasetLocation:
    """Published S3 locations for a single (tenant_id, dataset) Silver run."""

    silver_s3_prefix: str
    quarantine_s3_prefix: Optional[str]
    manifest_s3_key: str
    silver_stage_dir: Optional[Path] = None


def _upload_local_file(s3_storage: S3Storage, local_path: Path, s3_key: str) -> None:
    """Upload a local file via S3Storage (supporting both boto3 and LocalFakeS3Storage)."""
    if hasattr(s3_storage, "put_file"):
        s3_storage.put_file(s3_key, local_path)
    else:
        s3_storage.client.upload_file(str(local_path), s3_storage.config.bucket, s3_key)


def _upload_bytes(s3_storage: S3Storage, s3_key: str, payload: bytes) -> None:
    """Upload raw bytes (e.g., _manifest.json) via S3Storage."""
    if hasattr(s3_storage, "put_bytes"):
        s3_storage.put_bytes(s3_key, payload)
    else:
        s3_storage.client.put_object(
            Bucket=s3_storage.config.bucket,
            Key=s3_key,
            Body=payload,
            ContentType="application/json",
        )


def _delete_keys(s3_storage: S3Storage, keys: Sequence[str]) -> None:
    """Delete obsolete S3 objects cleanly after new objects are staged/uploaded."""
    if not keys:
        return
    if hasattr(s3_storage, "objects"):
        for key in keys:
            path = s3_storage.objects.pop(key, None)
            if path is not None and path.exists():
                path.unlink()
        return

    client = s3_storage.client
    bucket = s3_storage.config.bucket
    for idx in range(0, len(keys), 1000):
        batch = [{"Key": k} for k in keys[idx : idx + 1000]]
        client.delete_objects(Bucket=bucket, Delete={"Objects": batch})


class SilverWriter:
    """Writes staged Spark Parquet outputs, verifies isolation, and publishes safely to S3."""

    def __init__(self, s3_storage: S3Storage, config: Optional[SilverConfig] = None):
        self.s3_storage = s3_storage
        self.config = config or SilverConfig.from_env()

    def build_silver_prefix(self, tenant_id: str, dataset: str) -> str:
        base = self.config.silver_prefix.rstrip("/")
        return f"{base}/tenant_id={tenant_id}/dataset={dataset}/"

    def build_quarantine_prefix(self, tenant_id: str, dataset: str) -> str:
        base = self.config.quarantine_prefix.rstrip("/")
        return f"{base}/tenant_id={tenant_id}/dataset={dataset}/"

    def _stage_and_verify_parquet(
        self,
        spark: SparkSession,
        df: DataFrame,
        stage_dir: Path,
        tenant_id: str,
        dataset: str,
        expected_rows: int,
        stage_label: str,
    ) -> List[Path]:
        stage_dir.mkdir(parents=True, exist_ok=True)
        df.write.mode("overwrite").option("compression", "zstd").parquet(str(stage_dir))
        parquet_files = sorted(stage_dir.glob("*.parquet"))
        if expected_rows > 0 and not parquet_files:
            raise RuntimeError(
                f"[{stage_label}] Expected {expected_rows} rows but Spark wrote no Parquet files"
            )
        # Re-read staged Parquet to verify readability, exact row count, and tenant isolation in one pass
        verified_df = spark.read.parquet(str(stage_dir))
        actual_rows = verify_dataframe_tenant_isolation(
            verified_df,
            expected_tenant=tenant_id,
            expected_dataset=dataset,
            stage=stage_label,
        )
        if actual_rows != expected_rows:
            raise RuntimeError(
                f"[{stage_label}] Staged Parquet row count={actual_rows} != expected={expected_rows}"
            )
        return parquet_files

    def _publish_directory(
        self,
        local_parquet_files: Sequence[Path],
        target_prefix: str,
        manifest_payload: Dict[str, Any],
    ) -> str:
        existing_keys = sorted(self.s3_storage.list_objects([target_prefix]).keys())
        publish_token = uuid.uuid4().hex[:12]
        uploaded_keys: List[str] = []

        # Upload new part files first before removing prior files so partial failures don't destroy data
        for idx, part_file in enumerate(local_parquet_files):
            part_key = f"{target_prefix}part-{publish_token}-{idx:05d}.parquet"
            _upload_local_file(self.s3_storage, part_file, part_key)
            uploaded_keys.append(part_key)

        manifest_key = f"{target_prefix}_manifest.json"
        obsolete_keys = [
            k for k in existing_keys if k not in set(uploaded_keys) and k != manifest_key
        ]
        _delete_keys(self.s3_storage, obsolete_keys)
        _upload_bytes(
            self.s3_storage,
            manifest_key,
            json.dumps(manifest_payload, indent=2, sort_keys=True, default=str).encode("utf-8"),
        )
        return manifest_key

    def publish_dataset(
        self,
        spark: SparkSession,
        tenant_id: str,
        dataset: str,
        silver_df: DataFrame,
        quarantine_df: DataFrame,
        cleaned_rows: int,
        rejected_rows: int,
        metadata: Dict[str, Any],
        temp_root: Path,
    ) -> PublishedDatasetLocation:
        """Stage, verify, and publish Silver and Quarantine Parquet datasets atomically."""
        silver_prefix = self.build_silver_prefix(tenant_id, dataset)
        quarantine_prefix = self.build_quarantine_prefix(tenant_id, dataset)

        silver_stage = temp_root / "stage_silver" / tenant_id / dataset
        silver_parts = self._stage_and_verify_parquet(
            spark=spark,
            df=silver_df,
            stage_dir=silver_stage,
            tenant_id=tenant_id,
            dataset=dataset,
            expected_rows=cleaned_rows,
            stage_label="silver_output",
        )
        manifest_key = self._publish_directory(
            local_parquet_files=silver_parts,
            target_prefix=silver_prefix,
            manifest_payload={**metadata, "layer": "silver", "row_count": cleaned_rows},
        )

        published_quarantine_prefix: Optional[str] = None
        if rejected_rows > 0:
            quarantine_stage = temp_root / "stage_quarantine" / tenant_id / dataset
            quarantine_parts = self._stage_and_verify_parquet(
                spark=spark,
                df=quarantine_df,
                stage_dir=quarantine_stage,
                tenant_id=tenant_id,
                dataset=dataset,
                expected_rows=rejected_rows,
                stage_label="quarantine_output",
            )
            self._publish_directory(
                local_parquet_files=quarantine_parts,
                target_prefix=quarantine_prefix,
                manifest_payload={**metadata, "layer": "quarantine", "row_count": rejected_rows},
            )
            published_quarantine_prefix = quarantine_prefix
        else:
            # Clean any obsolete quarantine files from earlier runs when current run has 0 rejections
            stale_q = sorted(self.s3_storage.list_objects([quarantine_prefix]).keys())
            _delete_keys(self.s3_storage, stale_q)

        return PublishedDatasetLocation(
            silver_s3_prefix=silver_prefix,
            quarantine_s3_prefix=published_quarantine_prefix,
            manifest_s3_key=manifest_key,
            silver_stage_dir=silver_stage,
        )
