"""Tests for strict multi-tenant isolation and cross-tenant FK protection."""

from datetime import date, datetime, timezone
from pathlib import Path
import sys
import unittest

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from silver_fakes import BaseSilverTestCase, ecommerce_pack  # noqa: E402
from transform.silver.pipeline import SilverPipeline, SilverPipelineError  # noqa: E402


class TestSilverTenantIsolation(BaseSilverTestCase):
    def test_cross_tenant_row_contamination_rejected_and_tenant_refs_isolated(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        run_id = "run_isolation"
        self.mark_bronze_passed(run_id)

        # Tenant A has customer C0001; Tenant B does NOT have C0001 -> Tenant B's order referencing C0001 must be quarantined!
        cust_a = self.spark.createDataFrame(
            [("C0001", "Ali", "Hassan", "ali@a.com", "Egypt", date(2026, 1, 1), "tenant_a", "customers", "c.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        cust_b = self.spark.createDataFrame(
            [("C0002", "Mona", "Adel", "mona@b.com", "UAE", date(2026, 1, 1), "tenant_b", "customers", "c.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        ord_b = self.spark.createDataFrame(
            [("OB1", "C0001", date(2026, 2, 1), "delivered", 100, "tenant_b", "orders", "o.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        self.publish_bronze_df(run_id, "tenant_a", "customers", cust_a)
        self.publish_bronze_df(run_id, "tenant_b", "customers", cust_b)
        self.publish_bronze_df(run_id, "tenant_b", "orders", ord_b)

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

        ord_b_summary = next(
            s for s in report.dataset_summaries if s.tenant_id == "tenant_b" and s.dataset == "orders"
        )
        self.assertEqual(ord_b_summary.cleaned_rows, 0)
        self.assertEqual(ord_b_summary.rejected_rows, 1)
        self.assertEqual(ord_b_summary.rule_rejection_counts, {"ORD_INVALID_CUSTOMER_REF": 1})

        # Verify output partition isolation on S3
        silver_keys_a = self.s3.list_objects(["silver/tenant_id=tenant_a/"])
        self.assertTrue(all("tenant_id=tenant_a/" in k for k in silver_keys_a))

        # Now inject untrusted row-level tenant_id mismatch in Bronze -> must fail pipeline for that tenant
        bad_run = "run_bad_tenant"
        self.mark_bronze_passed(bad_run)
        spoofed_df = self.spark.createDataFrame(
            [("C0009", "Eve", "Spoof", "eve@x.com", "Egypt", date(2026, 1, 1), "tenant_other", "customers", "c.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        self.publish_bronze_df(bad_run, "tenant_a", "customers", spoofed_df)
        with self.assertRaises(SilverPipelineError):
            pipeline.run(bad_run)
        silver_run = self.silver_repo.get_latest_silver_run(bad_run)
        self.assertEqual(silver_run["status"], "FAILED")


if __name__ == "__main__":
    unittest.main()
