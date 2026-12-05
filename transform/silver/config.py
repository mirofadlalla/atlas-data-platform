"""Configuration and SparkSession builder for the Silver layer."""

from dataclasses import dataclass
import os
from typing import Optional

from pyspark.sql import SparkSession

from quality.bronze.config import ValidationConfig


@dataclass(frozen=True)
class SilverConfig:
    """Runtime settings for Silver PySpark transformations and S3/Postgres integration."""

    bucket: str = os.getenv("ATLAS_LAKE_BUCKET", "atlas-data-lake")
    bronze_prefix: str = os.getenv("ATLAS_BRONZE_PREFIX", "bronze/")
    silver_prefix: str = os.getenv("ATLAS_SILVER_PREFIX", "silver/")
    quarantine_prefix: str = os.getenv("ATLAS_QUARANTINE_PREFIX", "quarantine/")
    s3_endpoint_url: str = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
    s3_region: str = os.getenv("S3_REGION", "us-east-1")
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: str = os.getenv("POSTGRES_PORT", "5432")
    postgres_db: str = os.getenv("POSTGRES_DB", "atlas_metadata")
    postgres_user: str = os.getenv("POSTGRES_USER", "atlas")
    transformation_version: str = os.getenv("SILVER_TRANSFORMATION_VERSION", "1.0.0")
    canonical_version: str = os.getenv("SILVER_CANONICAL_VERSION", "1.0.0")
    spark_master: str = os.getenv("ATLAS_SPARK_MASTER", "local[*]")
    spark_app_name: str = os.getenv("ATLAS_SPARK_APP_NAME", "AtlasSilverPipeline")
    spark_s3_mode: str = os.getenv("ATLAS_SPARK_S3_MODE", "staged")
    spark_driver_host: str = os.getenv("SPARK_DRIVER_HOST", "127.0.0.1")
    spark_local_ip: str = os.getenv("SPARK_LOCAL_IP", "127.0.0.1")
    fail_fast_on_tenant_error: bool = (
        os.getenv("SILVER_FAIL_FAST", "false").lower() == "true"
    )

    @classmethod
    def from_env(cls) -> "SilverConfig":
        """Build a SilverConfig from current environment variables."""
        return cls(
            bucket=os.getenv("ATLAS_LAKE_BUCKET", "atlas-data-lake"),
            bronze_prefix=os.getenv("ATLAS_BRONZE_PREFIX", "bronze/"),
            silver_prefix=os.getenv("ATLAS_SILVER_PREFIX", "silver/"),
            quarantine_prefix=os.getenv("ATLAS_QUARANTINE_PREFIX", "quarantine/"),
            s3_endpoint_url=os.getenv("S3_ENDPOINT_URL", "http://minio:9000"),
            s3_region=os.getenv("S3_REGION", "us-east-1"),
            postgres_host=os.getenv("POSTGRES_HOST", "localhost"),
            postgres_port=os.getenv("POSTGRES_PORT", "5432"),
            postgres_db=os.getenv("POSTGRES_DB", "atlas_metadata"),
            postgres_user=os.getenv("POSTGRES_USER", "atlas"),
            transformation_version=os.getenv("SILVER_TRANSFORMATION_VERSION", "1.0.0"),
            canonical_version=os.getenv("SILVER_CANONICAL_VERSION", "1.0.0"),
            spark_master=os.getenv("ATLAS_SPARK_MASTER", "local[*]"),
            spark_app_name=os.getenv("ATLAS_SPARK_APP_NAME", "AtlasSilverPipeline"),
            spark_s3_mode=os.getenv("ATLAS_SPARK_S3_MODE", "staged"),
            spark_driver_host=os.getenv("SPARK_DRIVER_HOST", "127.0.0.1"),
            spark_local_ip=os.getenv("SPARK_LOCAL_IP", "127.0.0.1"),
            fail_fast_on_tenant_error=(
                os.getenv("SILVER_FAIL_FAST", "false").lower() == "true"
            ),
        )

    def to_validation_config(self) -> ValidationConfig:
        """Convert to ValidationConfig for shared ManifestRepository / S3Storage."""
        return ValidationConfig(
            bucket=self.bucket,
            bronze_prefix=self.bronze_prefix,
            s3_endpoint_url=self.s3_endpoint_url,
            s3_region=self.s3_region,
            postgres_host=self.postgres_host,
            postgres_port=self.postgres_port,
            postgres_db=self.postgres_db,
            postgres_user=self.postgres_user,
        )


def create_spark_session(config: Optional[SilverConfig] = None) -> SparkSession:
    """Create or reuse a local PySpark SparkSession configured for Silver processing."""
    cfg = config or SilverConfig.from_env()
    os.environ.setdefault("SPARK_LOCAL_IP", cfg.spark_local_ip)

    builder = (
        SparkSession.builder.appName(cfg.spark_app_name)
        .master(cfg.spark_master)
        .config("spark.driver.host", cfg.spark_driver_host)
        .config("spark.driver.bindAddress", cfg.spark_driver_host)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
    )

    if cfg.spark_s3_mode == "s3a":
        access_key = os.environ.get("MINIO_ROOT_USER", "")
        secret_key = os.environ.get("MINIO_ROOT_PASSWORD", "")
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", cfg.s3_endpoint_url)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config(
                "spark.hadoop.fs.s3a.connection.ssl.enabled",
                str(cfg.s3_endpoint_url.startswith("https://")).lower(),
            )
            .config("spark.hadoop.fs.s3a.access.key", access_key)
            .config("spark.hadoop.fs.s3a.secret.key", secret_key)
            .config(
                "spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem",
            )
        )

    return builder.getOrCreate()
