"""Unit tests for Silver customers dataset transformation."""

from datetime import date, datetime, timezone
from pathlib import Path
import sys
import unittest

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from silver_fakes import BaseSilverTestCase  # noqa: E402
from transform.silver.transformations.customers import transform_customers  # noqa: E402


class TestSilverCustomers(BaseSilverTestCase):
    def test_trim_blank_email_to_null_dedup_and_quarantine_invalid(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        rows = [
            ("C0001", "  Ali ", "Hassan ", " ALI@EXAMPLE.COM ", "Egypt", date(2026, 1, 1), "t1", "customers", "c.csv", ts),
            ("C0001", "  Ali ", "Hassan ", " ALI@EXAMPLE.COM ", "Egypt", date(2026, 1, 1), "t1", "customers", "c.csv", ts),
            ("C0002", "Mona", "Adel", "", "UAE", date(2026, 1, 2), "t1", "customers", "c.csv", ts),
            ("C0003", "Bad", "Email", "not-an-email", "Egypt", date(2026, 1, 3), "t1", "customers", "c.csv", ts),
            ("  ", "No", "Id", "ok@example.com", "Egypt", date(2026, 1, 4), "t1", "customers", "c.csv", ts),
        ]
        cols = [
            "customer_id", "first_name", "last_name", "email", "country",
            "created_at", "tenant_id", "dataset", "source_file", "ingested_at",
        ]
        df = self.spark.createDataFrame(rows, cols)

        res = transform_customers(
            df=df,
            ingestion_run_id="run_cust",
            transformation_version="1.0.0",
            schema_version=1,
        )

        self.assertEqual(res.input_rows, 5)
        self.assertEqual(res.accepted_rows, 3)
        self.assertEqual(res.rejected_rows, 2)
        self.assertEqual(res.input_rows, res.accepted_rows + res.rejected_rows)
        self.assertEqual(res.deduplicated_rows, 1)
        self.assertEqual(res.cleaned_rows, 2)
        self.assertEqual(res.rule_rejection_counts, {"CUST_INVALID_EMAIL": 1, "CUST_NULL_ID": 1})

        cleaned = {r["customer_id"]: r for r in res.cleaned_df.collect()}
        self.assertEqual(cleaned["C0001"]["first_name"], "Ali")
        self.assertEqual(cleaned["C0001"]["email"], "ali@example.com")
        self.assertIsNone(cleaned["C0002"]["email"])

        quarantine = res.quarantine_df.collect()
        self.assertEqual(len(quarantine), 2)
        q_rules = {r["validation_rule_id"] for r in quarantine}
        self.assertEqual(q_rules, {"CUST_INVALID_EMAIL", "CUST_NULL_ID"})


if __name__ == "__main__":
    unittest.main()
