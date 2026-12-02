import hashlib
import os
from pathlib import Path

import boto3
import psycopg

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data" / "generated"
BUCKET = "atlas-data-lake"

EXPECTED_TENANTS = ("tenant_001", "tenant_002", "tenant_003")
EXPECTED_DATASETS = ("customers", "products", "orders", "order_items", "returns")
EXPECTED_PAIRS = {
    (tenant, dataset)
    for tenant in EXPECTED_TENANTS
    for dataset in EXPECTED_DATASETS
}
EXPECTED_TOTAL_ROWS = 1301


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def get_s3_client():
    endpoint = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name="us-east-1",
    )


def main():
    conn = psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "atlas_metadata"),
        user=os.getenv("POSTGRES_USER", "atlas"),
        password=os.environ["POSTGRES_PASSWORD"],
    )

    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    COUNT(*) FILTER (WHERE status = 'SUCCESS'),
                    COALESCE(
                        SUM(row_count) FILTER (WHERE status = 'SUCCESS'),
                        0
                    ),
                    COUNT(*) FILTER (WHERE status = 'FAILED')
                FROM ingestion_manifest;
            """)
            successful_files, total_rows, failed_files = cur.fetchone()

            cur.execute("""
                SELECT tenant_id, dataset, checksum, row_count, s3_key
                FROM ingestion_manifest
                WHERE status = 'SUCCESS'
                ORDER BY tenant_id, dataset;
            """)
            success_rows = cur.fetchall()

        print(f"Successful files: {successful_files}")
        print(f"Total rows: {total_rows}")
        print(f"Failed files: {failed_files}")

        if successful_files != len(EXPECTED_PAIRS):
            raise RuntimeError(
                f"Expected {len(EXPECTED_PAIRS)} successful files, got {successful_files}"
            )

        if total_rows != EXPECTED_TOTAL_ROWS:
            raise RuntimeError(
                f"Expected {EXPECTED_TOTAL_ROWS} rows, got {total_rows}"
            )

        if failed_files != 0:
            raise RuntimeError(
                f"Found {failed_files} failed ingestion records"
            )

        seen_pairs = set()
        s3 = get_s3_client()

        for tenant_id, dataset, checksum, row_count, s3_key in success_rows:
            seen_pairs.add((tenant_id, dataset))

            if not s3_key:
                raise RuntimeError(f"Missing s3_key for {tenant_id}/{dataset}")

            s3.head_object(Bucket=BUCKET, Key=s3_key)

            csv_path = DATA_DIR / tenant_id / f"{dataset}.csv"
            if not csv_path.exists():
                raise RuntimeError(f"Missing source CSV: {csv_path}")

            actual_checksum = sha256_file(csv_path)
            if checksum != actual_checksum:
                raise RuntimeError(
                    f"Checksum mismatch for {tenant_id}/{dataset}: "
                    f"manifest={checksum}, local={actual_checksum}"
                )

            if not row_count or row_count <= 0:
                raise RuntimeError(
                    f"Invalid row_count={row_count} for {tenant_id}/{dataset}"
                )

        missing_pairs = EXPECTED_PAIRS - seen_pairs
        if missing_pairs:
            raise RuntimeError(
                f"Missing manifest entries for tenant/dataset pairs: {missing_pairs}"
            )

        print("S3 object parity: VERIFIED")
        print("Source CSV checksum consistency: VERIFIED")
        print("MANIFEST VALIDATION: SUCCESS")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
