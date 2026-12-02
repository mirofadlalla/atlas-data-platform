"""Configuration for metadata-driven Bronze validation."""

from dataclasses import dataclass, field
import os
from typing import Dict, List


@dataclass(frozen=True)
class DatasetQualityPolicy:
    """Optional technical quality constraints configured per dataset."""

    required_non_null_columns: tuple[str, ...] = ()
    unique_key_columns: tuple[str, ...] = ()
    allow_empty: bool = False


@dataclass(frozen=True)
class ValidationConfig:
    """Runtime configuration loaded from environment variables."""

    bucket: str = os.getenv("ATLAS_LAKE_BUCKET", "atlas-data-lake")
    bronze_prefix: str = os.getenv("ATLAS_BRONZE_PREFIX", "bronze/")
    s3_endpoint_url: str = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
    s3_region: str = os.getenv("S3_REGION", "us-east-1")
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: str = os.getenv("POSTGRES_PORT", "5432")
    postgres_db: str = os.getenv("POSTGRES_DB", "atlas_metadata")
    postgres_user: str = os.getenv("POSTGRES_USER", "atlas")
    max_workers: int = int(os.getenv("VALIDATION_MAX_WORKERS", "4"))
    s3_page_size: int = int(os.getenv("VALIDATION_S3_PAGE_SIZE", "1000"))
    allow_empty_datasets: bool = (
        os.getenv("VALIDATION_ALLOW_EMPTY", "false").lower() == "true"
    )
    allow_additive_schema_evolution: bool = (
        os.getenv("VALIDATION_ALLOW_ADDITIVE_SCHEMA", "true").lower() == "true"
    )
    allow_column_removal: bool = (
        os.getenv("VALIDATION_ALLOW_COLUMN_REMOVAL", "false").lower() == "true"
    )
    verify_parquet_checksum: bool = (
        os.getenv("VALIDATION_VERIFY_PARQUET_CHECKSUM", "true").lower() == "true"
    )
    dataset_policies: Dict[str, DatasetQualityPolicy] = field(default_factory=dict)

    @classmethod
    def from_env(cls) -> "ValidationConfig":
        """Create a ValidationConfig instance from current environment variables."""
        return cls(
            bucket=os.getenv("ATLAS_LAKE_BUCKET", "atlas-data-lake"),
            bronze_prefix=os.getenv("ATLAS_BRONZE_PREFIX", "bronze/"),
            s3_endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://minio:9000"),
            s3_region=os.getenv("S3_REGION", "us-east-1"),
            postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
            postgres_port=os.getenv("POSTGRES_PORT", "5432"),
            postgres_db=os.getenv("POSTGRES_DB", "atlas_metadata"),
            postgres_user=os.getenv("POSTGRES_USER", "atlas"),
            max_workers=max(1, int(os.getenv("VALIDATION_MAX_WORKERS", "4"))),
            s3_page_size=max(1, int(os.getenv("VALIDATION_S3_PAGE_SIZE", "1000"))),
            allow_empty_datasets=(
                os.getenv("VALIDATION_ALLOW_EMPTY", "false").lower() == "true"
            ),
            allow_additive_schema_evolution=(
                os.getenv("VALIDATION_ALLOW_ADDITIVE_SCHEMA", "true").lower() == "true"
            ),
            allow_column_removal=(
                os.getenv("VALIDATION_ALLOW_COLUMN_REMOVAL", "false").lower() == "true"
            ),
            verify_parquet_checksum=(
                os.getenv("VALIDATION_VERIFY_PARQUET_CHECKSUM", "true").lower() == "true"
            ),
        )


REQUIRED_BRONZE_METADATA_COLUMNS: Dict[str, tuple[str, ...]] = {
    "tenant_id": ("VARCHAR",),
    "dataset": ("VARCHAR",),
    "source_file": ("VARCHAR",),
    "ingested_at": ("TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ"),
}

# ده Dictionary بيحدد أنواع البيانات اللي نعتبر الانتقال بينها متوافقًا عند تغيير الـ Schema.
DEFAULT_WIDENING_COMPATIBILITY: Dict[str, List[str]] = {
    "TINYINT": ["SMALLINT", "INTEGER", "INT", "BIGINT", "HUGEINT", "DOUBLE", "DECIMAL"],
    "SMALLINT": ["INTEGER", "INT", "BIGINT", "HUGEINT", "DOUBLE", "DECIMAL"],
    "INTEGER": ["BIGINT", "HUGEINT", "DOUBLE", "DECIMAL"],
    "INT": ["BIGINT", "HUGEINT", "DOUBLE", "DECIMAL"],
    "FLOAT": ["DOUBLE"],
    "REAL": ["DOUBLE"],
    "DATE": ["TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ"],
    "TIMESTAMP": ["TIMESTAMP WITH TIME ZONE", "TIMESTAMPTZ"],
}
