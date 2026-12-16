"""End-to-end Silver pipeline tests (synthetic multi-dataset + live Postgres/MinIO)."""

from datetime import date, datetime, timezone
import os
from pathlib import Path
import sys
import tempfile
import unittest
import uuid

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR), str(PROJECT_ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

from examples.ecommerce import generate_data  # noqa: E402
from silver_fakes import BaseSilverTestCase, ecommerce_pack  # noqa: E402
import init_metadata  # noqa: E402
import ingest_bronze  # noqa: E402
import verify_bronze  # noqa: E402
import run_silver  # noqa: E402
from transform.silver.pipeline import SilverPipeline  # noqa: E402

HAS_LIVE_INFRA = bool(os.getenv("POSTGRES_PASSWORD") and os.getenv("MINIO_ROOT_USER"))


class TestSilverPipelineEndToEnd(BaseSilverTestCase):
    def test_synthetic_multi_file_all_five_datasets_and_validation(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        run_id = "run_e2e_synth"
        self.mark_bronze_passed(run_id)

        # Multi-file customers for new tenant_004 (beyond the 3 hardcoded tenants)
        c_part1 = self.spark.createDataFrame(
            [("C1", "Sara", "Ali", "sara@t4.com", "Egypt", date(2026, 1, 1), "tenant_004", "customers", "c1.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        c_part2 = self.spark.createDataFrame(
            [("C2", "Omar", "Adel", "", "UAE", date(2026, 1, 2), "tenant_004", "customers", "c2.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        p_df = self.spark.createDataFrame(
            [("P1", "Laptop", "Electronics", 1000, "tenant_004", "products", "p.csv", ts)],
            ["product_id", "product_name", "category", "unit_price", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        o_df = self.spark.createDataFrame(
            [("O1", "C1", date(2026, 2, 1), "delivered", 1000, "tenant_004", "orders", "o.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        oi_df = self.spark.createDataFrame(
            [
                ("OI1", "O1", "P1", 1, 1000, 1000, "tenant_004", "order_items", "oi.csv", ts),
                ("OI2", "O1", "P1", -1, 1000, -1000, "tenant_004", "order_items", "oi.csv", ts),
            ],
            ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "subtotal", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        ret_df = self.spark.createDataFrame(
            [
                ("R1", "OI1", date(2026, 2, 5), 1000, "damaged", "tenant_004", "returns", "r.csv", ts),
                ("R2", "OI2", date(2026, 2, 5), 500, "damaged", "tenant_004", "returns", "r.csv", ts),
            ],
            ["return_id", "order_item_id", "return_date", "refund_amount", "reason", "tenant_id", "dataset", "source_file", "ingested_at"],
        )

        self.publish_bronze_df(
            run_id, "tenant_004", "customers", c_part1,
            s3_key="bronze/tenant_id=tenant_004/dataset=customers/ingestion_date=2026-12-02/part1.parquet",
            checksum="chk_c1",
        )
        self.publish_bronze_df(
            run_id, "tenant_004", "customers", c_part2,
            s3_key="bronze/tenant_id=tenant_004/dataset=customers/ingestion_date=2026-12-02/part2.parquet",
            checksum="chk_c2",
        )
        self.publish_bronze_df(run_id, "tenant_004", "products", p_df)
        self.publish_bronze_df(run_id, "tenant_004", "orders", o_df)
        self.publish_bronze_df(run_id, "tenant_004", "order_items", oi_df)
        self.publish_bronze_df(run_id, "tenant_004", "returns", ret_df)

        pipeline = SilverPipeline(
            config=self.config,
            manifest_repo=self.manifest_repo,
            silver_repo=self.silver_repo,
            s3_storage=self.s3,
            spark=self.spark,
            rule_specs=ecommerce_pack(),
        )
        report = pipeline.run(run_id)
        self.assertEqual(report.status, "SUCCESS")
        self.assertEqual(report.total_input_rows, 8)
        self.assertEqual(report.total_accepted_rows, 6)
        self.assertEqual(report.total_rejected_rows, 2)
        self.assertEqual(report.total_cleaned_rows, 6)

        val = pipeline.validate_silver_run(run_id)
        self.assertEqual(val["status"], "PASSED")
        self.assertEqual(val["verified_datasets"], 5)


@unittest.skipUnless(HAS_LIVE_INFRA, "PostgreSQL/MinIO credentials not configured in environment")
class TestSilverLiveIntegration(unittest.TestCase):
    def test_live_bronze_to_silver_and_validation(self):
        init_metadata.ensure_manifest_table()
        live_run_id = f"test_silver_live__{uuid.uuid4().hex[:8]}"
        demo_dir = tempfile.TemporaryDirectory()
        self.addCleanup(demo_dir.cleanup)
        original_base = generate_data.BASE_DIR
        generate_data.BASE_DIR = Path(demo_dir.name)
        try:
            generate_data.main()
        finally:
            generate_data.BASE_DIR = original_base
        try:
            ingest_bronze.main(run_id=live_run_id, data_dir=Path(demo_dir.name))
            bronze_report = verify_bronze.main(run_id=live_run_id, persist=True)
            self.assertEqual(bronze_report.status, "PASSED")
            run_silver.main(run_id=live_run_id, mode="all", force=True)
        finally:
            with init_metadata.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM ingestion_runs WHERE run_id = %s",
                        (live_run_id,),
                    )


if __name__ == "__main__":
    unittest.main()
