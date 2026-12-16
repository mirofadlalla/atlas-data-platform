"""Unit tests for Silver order_items dataset transformation."""

from datetime import datetime, timezone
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
from transform.silver.transformations.order_items import transform_order_items  # noqa: E402


class TestSilverOrderItems(BaseSilverTestCase):
    def test_negative_quantity_and_invalid_product_order_refs_quarantined(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        orders_df = self.spark.createDataFrame([("O0001", "t1")], ["order_id", "tenant_id"])
        products_df = self.spark.createDataFrame([("P001", "t1")], ["product_id", "tenant_id"])
        rows = [
            ("OI001", "O0001", "P001", 2, 50, 100, "t1", "order_items", "oi.csv", ts),
            ("OI001", "O0001", "P001", 2, 50, 100, "t1", "order_items", "oi.csv", ts),
            ("OI002", "O0001", "P001", -5, 50, -250, "t1", "order_items", "oi.csv", ts),
            ("OI003", "O0001", "INVALID_PRODUCT", 1, 50, 50, "t1", "order_items", "oi.csv", ts),
            ("OI004", "MISSING_ORDER", "P001", 1, 50, 50, "t1", "order_items", "oi.csv", ts),
        ]
        cols = [
            "order_item_id", "order_id", "product_id", "quantity", "unit_price",
            "subtotal", "tenant_id", "dataset", "source_file", "ingested_at",
        ]
        raw_df = self.spark.createDataFrame(rows, cols)
        resolved = resolve_to_canonical_schema(
            df=raw_df,
            dataset="order_items",
            evolution_report=SchemaEvolutionReport("UNCHANGED", 1, "h", []),
            contract=ecommerce_canonical("order_items"),
        )
        res = transform_order_items(
            df=resolved.df,
            ingestion_run_id="run_oi",
            transformation_version="1.0.0",
            schema_version=1,
            orders_df=orders_df,
            products_df=products_df,
        )

        self.assertEqual(res.input_rows, 5)
        self.assertEqual(res.accepted_rows, 2)
        self.assertEqual(res.rejected_rows, 3)
        self.assertEqual(res.deduplicated_rows, 1)
        self.assertEqual(res.cleaned_rows, 1)
        self.assertEqual(res.rule_rejection_counts["ITEM_INVALID_QUANTITY"], 1)
        self.assertEqual(res.rule_rejection_counts["ITEM_INVALID_SUBTOTAL"], 1)
        self.assertEqual(res.rule_rejection_counts["ITEM_INVALID_PRODUCT_REF"], 1)
        self.assertEqual(res.rule_rejection_counts["ITEM_INVALID_ORDER_REF"], 1)

        out = res.cleaned_df.collect()[0]
        self.assertEqual(out["subtotal"], Decimal("100.00"))


if __name__ == "__main__":
    unittest.main()
