"""Spark is available and can aggregate (replaces the old root-level test_spark.py script)."""

import sys
import unittest
from pathlib import Path

TESTS_DIR = Path(__file__).resolve().parent
for p in (str(TESTS_DIR.parent), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from silver_fakes import get_test_spark  # noqa: E402


class TestSparkSmoke(unittest.TestCase):
    def test_group_by_sum(self):
        spark = get_test_spark()
        df = spark.createDataFrame(
            [(1, "tenant_a", 500), (2, "tenant_a", 300), (3, "tenant_b", 700)],
            ["order_id", "tenant_id", "amount"],
        )
        totals = {r["tenant_id"]: r["sum(amount)"] for r in df.groupBy("tenant_id").sum("amount").collect()}
        self.assertEqual(totals, {"tenant_a": 800, "tenant_b": 700})


if __name__ == "__main__":
    unittest.main()
