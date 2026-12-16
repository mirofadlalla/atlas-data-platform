"""Unit tests for Silver products dataset transformation."""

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
from transform.silver.transformations.products import transform_products  # noqa: E402


class TestSilverProducts(BaseSilverTestCase):
    def test_price_casting_validation_and_deduplication(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        rows = [
            ("P001", " Laptop ", " Electronics ", 1200, "t1", "products", "p.csv", ts),
            ("P001", " Laptop ", " Electronics ", 1200, "t1", "products", "p.csv", ts),
            ("P002", "", "Electronics", 25, "t1", "products", "p.csv", ts),
            ("P003", "BadPrice", "Electronics", -10, "t1", "products", "p.csv", ts),
            ("", "MissingId", "Electronics", 15, "t1", "products", "p.csv", ts),
        ]
        cols = [
            "product_id", "product_name", "category", "unit_price",
            "tenant_id", "dataset", "source_file", "ingested_at",
        ]
        raw_df = self.spark.createDataFrame(rows, cols)
        resolved = resolve_to_canonical_schema(
            df=raw_df,
            dataset="products",
            evolution_report=SchemaEvolutionReport("UNCHANGED", 1, "h", []),
            contract=ecommerce_canonical("products"),
        )
        res = transform_products(
            df=resolved.df,
            ingestion_run_id="run_prod",
            transformation_version="1.0.0",
            schema_version=1,
        )

        self.assertEqual(res.input_rows, 5)
        self.assertEqual(res.accepted_rows, 2)
        self.assertEqual(res.rejected_rows, 3)
        self.assertEqual(res.deduplicated_rows, 1)
        self.assertEqual(res.cleaned_rows, 1)
        self.assertEqual(
            res.rule_rejection_counts,
            {"PROD_NULL_NAME": 1, "PROD_INVALID_PRICE": 1, "PROD_NULL_ID": 1},
        )
        row = res.cleaned_df.collect()[0]
        self.assertEqual(row["product_name"], "Laptop")
        self.assertEqual(row["unit_price"], Decimal("1200.00"))


if __name__ == "__main__":
    unittest.main()
