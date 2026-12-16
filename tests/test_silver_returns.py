"""Unit tests for Silver returns dataset transformation."""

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
from transform.silver.transformations.returns import transform_returns  # noqa: E402


class TestSilverReturns(BaseSilverTestCase):
    def test_negative_refund_and_invalid_order_item_ref_quarantined(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        order_items_df = self.spark.createDataFrame([("OI001", "t1")], ["order_item_id", "tenant_id"])
        rows = [
            ("R0001", "OI001", date(2026, 10, 1), 90, " DAMAGED ", "t1", "returns", "r.csv", ts),
            ("R0001", "OI001", date(2026, 10, 1), 90, " DAMAGED ", "t1", "returns", "r.csv", ts),
            ("R0002", "OI001", date(2026, 10, 2), -100, "wrong_item", "t1", "returns", "r.csv", ts),
            ("R0003", "OI999", date(2026, 10, 3), 50, "customer_request", "t1", "returns", "r.csv", ts),
        ]
        cols = [
            "return_id", "order_item_id", "return_date", "refund_amount",
            "reason", "tenant_id", "dataset", "source_file", "ingested_at",
        ]
        raw_df = self.spark.createDataFrame(rows, cols)
        resolved = resolve_to_canonical_schema(
            df=raw_df,
            dataset="returns",
            evolution_report=SchemaEvolutionReport("UNCHANGED", 1, "h", []),
            contract=ecommerce_canonical("returns"),
        )
        res = transform_returns(
            df=resolved.df,
            ingestion_run_id="run_ret",
            transformation_version="1.0.0",
            schema_version=1,
            order_items_df=order_items_df,
        )

        self.assertEqual(res.input_rows, 4)
        self.assertEqual(res.accepted_rows, 2)
        self.assertEqual(res.rejected_rows, 2)
        self.assertEqual(res.deduplicated_rows, 1)
        self.assertEqual(res.cleaned_rows, 1)
        self.assertEqual(res.rule_rejection_counts["RET_INVALID_REFUND"], 1)
        self.assertEqual(res.rule_rejection_counts["RET_INVALID_ORDER_ITEM_REF"], 1)

        out = res.cleaned_df.collect()[0]
        self.assertEqual(out["reason"], "damaged")
        self.assertEqual(out["refund_amount"], Decimal("90.00"))


if __name__ == "__main__":
    unittest.main()
