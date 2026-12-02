import os
import tempfile
from pathlib import Path

import boto3
import duckdb

EXPECTED_TENANTS = ("tenant_001", "tenant_002", "tenant_003")
EXPECTED_DATASETS = ("customers", "products", "orders", "order_items", "returns")
EXPECTED_PAIRS = {
    (tenant, dataset)
    for tenant in EXPECTED_TENANTS
    for dataset in EXPECTED_DATASETS
}
EXPECTED_TOTAL_ROWS = 1301

BUCKET = "atlas-data-lake"
PREFIX = "bronze/"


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
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    objects = []

    for page in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX):
        objects.extend(page.get("Contents", []))

    assert len(objects) == len(EXPECTED_PAIRS), (
        f"Expected {len(EXPECTED_PAIRS)} files, found {len(objects)}"
    )

    print(f"Found {len(objects)} Parquet files\n")

    seen_pairs = set()
    total_rows = 0

    with tempfile.TemporaryDirectory() as temp_dir:
        with duckdb.connect() as con:
            for obj in sorted(objects, key=lambda x: x["Key"]):
                key = obj["Key"] # bronze/tenant_id=tenant_001/dataset=orders/data.parquet
                parts = key.split("/")

            #     parts = [
            #     "bronze",
            #     "tenant_id=tenant_001",
            #     "dataset=orders",
            #     "data.parquet"
            # ]

                expected_tenant = parts[1].split("=", 1)[1]
                dataset = parts[2].split("=", 1)[1]
                seen_pairs.add((expected_tenant, dataset))

                local_file = Path(temp_dir) / Path(key).name
                s3.download_file(BUCKET, key, str(local_file))

                result = con.execute(
                    """
                    SELECT
                        COUNT(*) AS row_count,
                        COUNT(DISTINCT tenant_id) AS tenant_count,
                        MIN(tenant_id) AS actual_tenant,
                        COUNT(DISTINCT dataset) AS dataset_count,
                        MIN(dataset) AS actual_dataset
                    FROM read_parquet(?)
                    """,
                    [str(local_file)],
                ).fetchone()

                (
                    row_count,
                    tenant_count,
                    actual_tenant,
                    dataset_count,
                    actual_dataset,
                ) = result

                assert row_count > 0, f"Empty dataset: {key}"
                assert tenant_count == 1, f"Tenant isolation failed: {key}"
                assert actual_tenant == expected_tenant, f"Tenant mismatch: {key}"
                assert dataset_count == 1, f"Dataset isolation failed: {key}"
                assert actual_dataset == dataset, f"Dataset mismatch: {key}"

                total_rows += row_count
                print(f"PASS | {expected_tenant} | {dataset} | {row_count} rows")

            missing_pairs = EXPECTED_PAIRS - seen_pairs
            assert not missing_pairs, f"Missing tenant/dataset files: {missing_pairs}"
            assert total_rows == EXPECTED_TOTAL_ROWS, (
                f"Expected {EXPECTED_TOTAL_ROWS} total rows, found {total_rows}"
            )

            # Verify schema evolution on tenant_003 orders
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

            print(f"\nTotal Bronze rows: {total_rows}")
            print("Schema evolution: VERIFIED")
            print("Tenant isolation: VERIFIED")
            print("Bronze validation: SUCCESS")


if __name__ == "__main__":
    main()
