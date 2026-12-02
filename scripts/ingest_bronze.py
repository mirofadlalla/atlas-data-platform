import argparse # 	استقبال Arguments من Terminal
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
from typing import Optional
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data" / "generated"
TEMP_DIR = PROJECT_ROOT / "data" / "bronze_temp"

BUCKET = os.getenv("ATLAS_LAKE_BUCKET", "atlas-data-lake")
ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")


from init_metadata import (
        ensure_manifest_table,
        finish_ingestion_run,
        get_manifest_record,
        record_manifest,
        record_run_file,
        start_ingestion_run,
    )


def get_s3_client():
    config = Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        retries={
            "max_attempts": 5,
            "mode": "standard",
        },
        connect_timeout=10,
        read_timeout=60,
    )
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name=os.getenv("S3_REGION", "us-east-1"),
        config=config,
    )


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest for file integrity tracking."""
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def resolve_run_id(explicit_run_id: Optional[str] = None) -> str:
    if explicit_run_id:
        return explicit_run_id
    env_run_id = os.getenv("ATLAS_RUN_ID") or os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
    if env_run_id:
        return env_run_id
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"cli__{ts}_{uuid.uuid4().hex[:8]}"


def ingest_file(
    csv_path: Path,
    tenant_id: str,
    run_id: Optional[str] = None,
    s3_client=None,
) -> str:
    """Ingest a single CSV into Bronze Parquet, returning SUCCESS or SKIPPED.

                    Read CSV & Calculate SHA-256
                    Check Manifest for Existing Successful File
                    Prepare Bronze Output Path & S3 Key
                    Convert CSV to Parquet using DuckDB
                    Calculate Row Count, Size & Checksum
                    Upload Parquet to MinIO
                    Record Manifest in PostgreSQL
                    Record File Outcome in Current Run
    """
    dataset = csv_path.stem # we assume the dataset name is the stem of the CSV file (without extension)
    file_hash = sha256_file(csv_path)

    existing = get_manifest_record(tenant_id, dataset, file_hash)
    if existing and existing["status"] == "SUCCESS":
        if run_id:
            record_run_file(
                run_id=run_id,
                manifest_id=existing["id"],
                tenant_id=tenant_id,
                dataset=dataset,
                source_file=csv_path.name,
                checksum=file_hash,
                outcome="SKIPPED",
            )
        print(
            f"SKIPPED | {tenant_id} | {dataset} | "
            "Already recorded in manifest"
        )
        return "SKIPPED"

    ingestion_date = datetime.now(timezone.utc).date().isoformat()
    ingested_at = datetime.now(timezone.utc)

    output_dir = TEMP_DIR / tenant_id / dataset
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = output_dir / f"{dataset}-{file_hash}.parquet"

    # بنستخدم Hive-style partitioning في تنظيم الـ Object Keys.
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

        # نستخدم DuckDB لتحويل CSV إلى Parquet مع إضافة أعمدة إضافية للـ metadata.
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
            # نحسب عدد الصفوف في الـ Parquet الناتج للتحقق من صحة التحويل.
            row_count = con.execute(
                "SELECT COUNT(*) FROM read_parquet(?)",
                [str(parquet_path)],
            ).fetchone()[0]

        parquet_size = parquet_path.stat().st_size # parquet_size: حجم ملف Parquet بالـ Bytes.
        parquet_hash = sha256_file(parquet_path) # parquet_hash: SHA-256 للملف بعد التحويل.

        client = s3_client or get_s3_client()
        client.upload_file(
            str(parquet_path),
            BUCKET,
            object_key,
        )

        manifest_id = record_manifest(
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=csv_path.name,
            checksum=file_hash,
            status="SUCCESS",
            row_count=row_count,
            s3_key=object_key,
            ingested_at=ingested_at,
            file_size_bytes=parquet_size,
            parquet_checksum=parquet_hash,
        )

        # هنا بنسجل إن الملف ده اتعالج بنجاح ضمن الـ Pipeline Run الحالية.
        if run_id:
            record_run_file(
                run_id=run_id,
                manifest_id=manifest_id,
                tenant_id=tenant_id,
                dataset=dataset,
                source_file=csv_path.name,
                checksum=file_hash,
                outcome="SUCCESS",
            )

        print(
            f"SUCCESS | {tenant_id} | {dataset} | "
            f"{row_count} rows | Manifest recorded"
        )
        return "SUCCESS"

    except Exception as exc:
        error_msg = str(exc)[:4000]
        manifest_id = record_manifest(
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=csv_path.name,
            checksum=file_hash,
            status="FAILED",
            s3_key=object_key,
            error_message=error_msg,
        )
        if run_id:
            record_run_file(
                run_id=run_id,
                manifest_id=manifest_id,
                tenant_id=tenant_id,
                dataset=dataset,
                source_file=csv_path.name,
                checksum=file_hash,
                outcome="FAILED",
                error_message=error_msg,
            )
        raise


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


def main(run_id: Optional[str] = None, data_dir: Path = DATA_DIR) -> str:
    if not data_dir.exists():
        raise FileNotFoundError(f"Data directory not found: {data_dir}")

    active_run_id = resolve_run_id(run_id)
    client = get_s3_client()

    ensure_manifest_table()
    ensure_bucket_exists(client, BUCKET)

    # ده List Comprehension بيجمع كل ملفات CSV الموجودة داخل فولدرات الـ Tenants.
    discovered = [
        (tenant_dir.name, csv_path)
        for tenant_dir in sorted(p for p in data_dir.iterdir() if p.is_dir())
        for csv_path in sorted(tenant_dir.glob("*.csv"))
    ]

    start_ingestion_run(
        run_id=active_run_id,
        dag_id=os.getenv("AIRFLOW_CTX_DAG_ID"),
        expected_file_count=len(discovered),
    )

    failures = []
    processed = 0

    for tenant_id, csv_path in discovered:
        try:
            ingest_file(
                csv_path,
                tenant_id,
                run_id=active_run_id,
                s3_client=client,
            )
            processed += 1
        except Exception as exc:
            failures.append(
                {
                    "tenant": tenant_id,
                    "dataset": csv_path.stem,
                    "error": str(exc),
                }
            )
            print(f"FAILED | {tenant_id} | {csv_path.stem} | {exc}")

    if failures:
        run_status = "PARTIAL_FAILURE" if processed > 0 else "FAILED"
        finish_ingestion_run(
            run_id=active_run_id,
            status=run_status,
            expected_file_count=len(discovered),
            error_summary=f"{len(failures)} file(s) failed during ingestion",
        )
        print(f"\nIngestion failed ({run_status}): {len(failures)} file(s) | run_id={active_run_id}")
        for failure in failures:
            print(failure)
        raise SystemExit(1)

    finish_ingestion_run(
        run_id=active_run_id,
        status="SUCCESS",
        expected_file_count=len(discovered),
    )
    print(f"\nBronze ingestion completed successfully. run_id={active_run_id}")
    return active_run_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest generated CSVs into Bronze Parquet.")
    parser.add_argument("--run-id", default=None, help="Explicit ingestion run_id.")
    args = parser.parse_args()
    main(run_id=args.run_id)
