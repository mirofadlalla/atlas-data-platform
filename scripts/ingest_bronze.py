
import os
import hashlib
from pathlib import Path
from datetime import datetime, timezone

import boto3
import duckdb
from botocore.config import Config
from botocore.exceptions import ClientError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data" / "generated"
TEMP_DIR = PROJECT_ROOT / "data" / "bronze_temp"

BUCKET = "atlas-data-lake"
ENDPOINT = os.getenv(
    "S3_ENDPOINT_URL",
    "http://minio:9000"
)

try:
    from init_metadata import (
        ensure_manifest_table,
        get_manifest_status,
        record_manifest,
    )
except ImportError:
    from scripts.init_metadata import (
        ensure_manifest_table,
        get_manifest_status,
        record_manifest,
    )

config=Config(
    signature_version="s3v4",
    s3={"addressing_style": "path"},
    retries={
        "max_attempts": 5,
        "mode": "standard",
    },
    connect_timeout=10,
    read_timeout=60,
)

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    region_name="us-east-1",
    # config=Config(
    #     signature_version="s3v4",
    #     s3={"addressing_style": "path"},
    # ), added retries and timeouts to the config to avoid connection issues with minio in docker-compose
    config=config
)

def sha256_file(path: Path) -> str:
    '''
    File Integrity: SHA-256 Checksum
    '''
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"



def ingest_file(csv_path: Path, tenant_id: str):
    dataset = csv_path.stem
    file_hash = sha256_file(csv_path)

    # Check PostgreSQL manifest first
    existing_status = get_manifest_status(
        tenant_id,
        dataset,
        file_hash,
    )

    if existing_status == "SUCCESS":
        print(
            f"SKIPPED | {tenant_id} | {dataset} | "
            "Already recorded in manifest"
        )
        return

    ingestion_date = datetime.now(timezone.utc).date().isoformat()
    ingested_at = datetime.now(timezone.utc)

    output_dir = TEMP_DIR / tenant_id / dataset
    output_dir.mkdir(parents=True, exist_ok=True)

    parquet_path = output_dir / f"{dataset}-{file_hash}.parquet"

    object_key = (
        f"bronze/tenant_id={tenant_id}/"
        f"dataset={dataset}/"
        f"ingestion_date={ingestion_date}/"
        f"{parquet_path.name}"
    )

    try:
        source_sql = sql_string(str(csv_path))
        output_sql = sql_string(str(parquet_path))
        tenant_sql = sql_string(tenant_id)
        dataset_sql = sql_string(dataset)
        file_sql = sql_string(csv_path.name)
        timestamp_sql = sql_string(ingested_at.isoformat())


        #SELECT *, tenant_id, dataset, source_file, ingested_at
        # إحنا مش بس بننقل البيانات، لكن بنضيف Metadata Columns لكل Row.

        # وده اسمه Data Enrichment.
        # ليه؟

        # لأن لما البيانات تدخل الـ Data Lake، كل Row بيبقى عارف:
        # - تابع لأنهي Tenant؟
        # - تابع لأنهي Dataset؟
        # - جه من أنهي Source File؟
        # - اتعمله Ingestion إمتى؟
        query = f"""
            COPY (
                SELECT
                    *,
                    {tenant_sql} AS tenant_id,
                    {dataset_sql} AS dataset,
                    {file_sql} AS source_file,
                    CAST({timestamp_sql} AS TIMESTAMPTZ)
                        AS ingested_at
                FROM read_csv_auto({source_sql}, header = true)
            )
            TO {output_sql}
            (FORMAT PARQUET, COMPRESSION ZSTD)
        """

        with duckdb.connect() as con:
            con.execute(query)

            row_count = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?)",
                [str(parquet_path)],
            ).fetchone()[0]

        s3.upload_file(
            str(parquet_path),
            BUCKET,
            object_key,
        )

        record_manifest(
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=csv_path.name,
            checksum=file_hash,
            status="SUCCESS",
            row_count=row_count,
            s3_key=object_key,
            ingested_at=ingested_at,
        )

        print(
            f"SUCCESS | {tenant_id} | {dataset} | "
            f"{row_count} rows | Manifest recorded"
        )

    except Exception as exc:
        record_manifest(
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=csv_path.name,
            checksum=file_hash,
            status="FAILED",
            s3_key=object_key,
            error_message=str(exc)[:4000],
        )

        raise



# def main():
#     if not DATA_DIR.exists():
#         raise FileNotFoundError(f"Data directory not found: {DATA_DIR}")

#     tenants = sorted(path for path in DATA_DIR.iterdir() if path.is_dir())

#     for tenant_dir in tenants:
#         tenant_id = tenant_dir.name

#         for csv_path in sorted(tenant_dir.glob("*.csv")):
#             ingest_file(csv_path, tenant_id)

#     print("\nBronze ingestion completed.")

# 2. خلّي فشل ملف ما يوقفش بقية الملفات
def ensure_bucket_exists(client, bucket_name: str):
    try:
        client.head_bucket(Bucket=bucket_name)
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchBucket", "NotFound"}:
            client.create_bucket(Bucket=bucket_name)
            print(f"Created S3 bucket: {bucket_name}")
        else:
            raise


def main():
    if not DATA_DIR.exists():
        raise FileNotFoundError(
            f"Data directory not found: {DATA_DIR}"
        )

    ensure_manifest_table()
    ensure_bucket_exists(s3, BUCKET)

    failures = []

    tenants = sorted(
        path for path in DATA_DIR.iterdir()
        if path.is_dir()
    )

    for tenant_dir in tenants:
        tenant_id = tenant_dir.name

        for csv_path in sorted(tenant_dir.glob("*.csv")):
            try:
                ingest_file(csv_path, tenant_id)

            except Exception as exc:
                failures.append({
                    "tenant": tenant_id,
                    "dataset": csv_path.stem,
                    "error": str(exc),
                })

                print(
                    f"FAILED | {tenant_id} | "
                    f"{csv_path.stem} | {exc}"
                )

    if failures:
        print(f"\nIngestion failed: {len(failures)} file(s)")

        for failure in failures:
            print(failure)

        raise SystemExit(1)

    print("\nBronze ingestion completed successfully.")

if __name__ == "__main__":
    main()