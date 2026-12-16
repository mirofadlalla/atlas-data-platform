"""Unit tests for Silver orders dataset transformation and evolved column preservation."""

from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
import sys
import unittest

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from silver_fakes import BaseSilverTestCase, ecommerce_canonical  # noqa: E402
from transform.silver.schema_registry import SchemaEvolutionReport  # noqa: E402
from transform.silver.schema_resolver import resolve_to_canonical_schema  # noqa: E402
from transform.silver.transformations.orders import transform_orders  # noqa: E402


class TestSilverOrders(BaseSilverTestCase):
    def test_orders_fk_validation_dedup_and_evolved_columns_preserved(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        customers_df = self.spark.createDataFrame(
            [("C0001", "t1")],
            ["customer_id", "tenant_id"],
        )
        rows = [
            ("O0001", "C0001", date(2026, 5, 1), " DELIVERED ", 250, " sar ", " MOBILE ", date(2026, 5, 2), "extra_val", "t1", "orders", "o.csv", ts),
            ("O0001", "C0001", date(2026, 5, 1), " DELIVERED ", 250, " sar ", " MOBILE ", date(2026, 5, 2), "extra_val", "t1", "orders", "o.csv", ts),
            ("O0002", "", date(2026, 5, 2), "pending", 100, "USD", "web", date(2026, 5, 2), "x", "t1", "orders", "o.csv", ts),
            ("O0003", "C9999", date(2026, 5, 3), "unknown_status", -5, "USD", "web", date(2026, 5, 3), "x", "t1", "orders", "o.csv", ts),
        ]
        cols = [
            "order_id", "customer_id", "order_date", "status", "total_amount",
            "currency", "sales_channel", "source_updated_at", "custom_tag",
            "tenant_id", "dataset", "source_file", "ingested_at",
        ]
        raw_df = self.spark.createDataFrame(rows, cols)
        resolved = resolve_to_canonical_schema(
            df=raw_df,
            dataset="orders",
            evolution_report=SchemaEvolutionReport("ADDITIVE_EVOLUTION", 2, "h", []),
            contract=ecommerce_canonical("orders"),
        )
        self.assertIn("custom_tag", resolved.preserved_extra_columns)

        res = transform_orders(
            df=resolved.df,
            ingestion_run_id="run_ord",
            transformation_version="1.0.0",
            schema_version=2,
            customers_df=customers_df,
        )

        self.assertEqual(res.input_rows, 4)
        self.assertEqual(res.accepted_rows, 2)
        self.assertEqual(res.rejected_rows, 2)
        self.assertEqual(res.deduplicated_rows, 1)
        self.assertEqual(res.cleaned_rows, 1)
        self.assertEqual(res.rule_rejection_counts["ORD_NULL_CUSTOMER_ID"], 1)
        self.assertEqual(res.rule_rejection_counts["ORD_INVALID_CUSTOMER_REF"], 1)
        self.assertEqual(res.rule_rejection_counts["ORD_INVALID_STATUS"], 1)
        self.assertEqual(res.rule_rejection_counts["ORD_INVALID_TOTAL"], 1)

        out = res.cleaned_df.collect()[0]
        self.assertEqual(out["status"], "delivered")
        self.assertEqual(out["total_amount"], Decimal("250.00"))
        self.assertEqual(out["currency"], "SAR")
        self.assertEqual(out["sales_channel"], "mobile")
        self.assertEqual(out["custom_tag"], "extra_val")


if __name__ == "__main__":
    unittest.main()
