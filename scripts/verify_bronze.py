
import os
import tempfile
from pathlib import Path

import boto3
import duckdb

ENDPOINT =os.getenv(
    "S3_ENDPOINT_URL",
    "http://minio:9000"
)

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    region_name="us-east-1",
)

BUCKET = "atlas-data-lake"
PREFIX = "bronze/"

paginator = s3.get_paginator("list_objects_v2")
objects = []

for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
    objects.extend(page.get("Contents", []))

assert len(objects) == 15, f"Expected 15 files, found {len(objects)}"

print(f"Found {len(objects)} Parquet files\n")

with tempfile.TemporaryDirectory() as temp_dir:
    with duckdb.connect() as con:
        for obj in sorted(objects, key=lambda x: x["Key"]):
            key = obj["Key"]
            parts = key.split("/")

            expected_tenant = parts[1].split("=", 1)[1]
            dataset = parts[2].split("=", 1)[1]

            local_file = Path(temp_dir) / Path(key).name
            s3.download_file(BUCKET, key, str(local_file))

            result = con.execute(
                """
                SELECT
                    COUNT(*) AS row_count,
                    COUNT(DISTINCT tenant_id) AS tenant_count,
                    MIN(tenant_id) AS actual_tenant
                FROM read_parquet(?)
                """,
                [str(local_file)],
            ).fetchone()

            row_count, tenant_count, actual_tenant = result

            assert row_count > 0, f"Empty dataset: {key}"
            assert tenant_count == 1, f"Tenant isolation failed: {key}"
            assert actual_tenant == expected_tenant, (
                f"Tenant mismatch: {key}"
            )

            print(
                f"PASS | {expected_tenant} | {dataset} | "
                f"{row_count} rows"
            )

        # Verify schema evolution
        orders_key = next(
            obj["Key"]
            for obj in objects
            if "tenant_id=tenant_003/dataset=orders/" in obj["Key"]
        )

        orders_file = Path(temp_dir) / "tenant_003_orders.parquet"
        s3.download_file(BUCKET, orders_key, str(orders_file))

        columns = [
            row[0]
            for row in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)",
                [str(orders_file)],
            ).fetchall()
        ]

        expected_columns = {
            "currency",
            "sales_channel",
            "source_updated_at",
            "tenant_id",
            "source_file",
            "ingested_at",
        }

        missing = expected_columns - set(columns)
        assert not missing, f"Missing evolved columns: {missing}"

        print("\nSchema evolution: VERIFIED")
        print("Tenant isolation: VERIFIED")
        print("Bronze validation: SUCCESS")
