"""Bronze Parquet reader and strict tenant-isolation verification for Silver."""

from pathlib import Path
from typing import List, Optional, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from quality.bronze.manifest_repository import ExpectedFileRecord
from quality.bronze.s3_storage import S3Storage
from transform.silver.config import SilverConfig


class TenantIsolationError(RuntimeError):
    """Raised when Bronze or Silver data violates strict tenant/dataset boundaries."""


def verify_dataframe_tenant_isolation(
    df: DataFrame,
    expected_tenant: str,
    expected_dataset: str,
    stage: str = "bronze_input",
) -> int:
    """Verify every row in df belongs strictly to expected_tenant and expected_dataset."""
    if "tenant_id" not in df.columns or "dataset" not in df.columns:
        raise TenantIsolationError(
            f"[{stage}] Missing required tenant_id/dataset columns for "
            f"{expected_tenant}/{expected_dataset}"
        )

    stats = df.agg(
        F.count(F.lit(1)).alias("total_rows"),
        F.sum(
            F.when(
                F.col("tenant_id").isNull() | (F.col("tenant_id") != expected_tenant),
                1,
            ).otherwise(0)
        ).alias("bad_tenants"),
        F.sum(
            F.when(
                F.col("dataset").isNull() | (F.col("dataset") != expected_dataset),
                1,
            ).otherwise(0)
        ).alias("bad_datasets"),
    ).collect()[0]

    total_rows = int(stats["total_rows"] or 0)
    bad_tenants = int(stats["bad_tenants"] or 0)
    bad_datasets = int(stats["bad_datasets"] or 0)

    if bad_tenants > 0:
        raise TenantIsolationError(
            f"[{stage}] Cross-tenant contamination or mismatch detected for "
            f"expected tenant '{expected_tenant}' in dataset '{expected_dataset}': "
            f"{bad_tenants} invalid row(s)"
        )
    if bad_datasets > 0:
        raise TenantIsolationError(
            f"[{stage}] Dataset mismatch detected for {expected_tenant}/{expected_dataset}: "
            f"{bad_datasets} invalid row(s)"
        )
    return total_rows


class BronzeReader:
    """Reads validated Bronze Parquet artifacts for a single (tenant_id, dataset)."""

    def __init__(self, s3_storage: S3Storage, config: Optional[SilverConfig] = None):
        self.s3_storage = s3_storage
        self.config = config or SilverConfig.from_env()

    def read_dataset(
        self,
        spark: SparkSession,
        tenant_id: str,
        dataset: str,
        records: Sequence[ExpectedFileRecord],
        temp_root: Path,
    ) -> DataFrame:
        """Load one or more Bronze Parquet files for (tenant_id, dataset) into Spark."""
        if not records:
            raise ValueError(f"No Bronze file records provided for {tenant_id}/{dataset}")

        per_file_dfs: List[DataFrame] = []
        for rec in records:
            if rec.tenant_id != tenant_id or rec.dataset != dataset:
                raise TenantIsolationError(
                    f"Manifest record {rec.tenant_id}/{rec.dataset} does not match "
                    f"authorized scope {tenant_id}/{dataset}"
                )
            if not rec.s3_key:
                raise ValueError(f"Missing s3_key for {tenant_id}/{dataset}")

            if self.config.spark_s3_mode == "s3a":
                uri = f"s3a://{self.config.bucket}/{rec.s3_key.lstrip('/')}"
                file_df = spark.read.parquet(uri)
            else:
                local_path = self.s3_storage.download_to_temp(rec.s3_key, temp_root)
                file_df = spark.read.parquet(str(local_path))

            if "_atlas_source_s3_key" not in file_df.columns:
                file_df = file_df.withColumn("_atlas_source_s3_key", F.lit(rec.s3_key))
            per_file_dfs.append(file_df)

        combined = per_file_dfs[0]
        for extra_df in per_file_dfs[1:]:
            combined = combined.unionByName(extra_df, allowMissingColumns=True)

        verify_dataframe_tenant_isolation(
            combined,
            expected_tenant=tenant_id,
            expected_dataset=dataset,
            stage="bronze_input",
        )
        return combined
