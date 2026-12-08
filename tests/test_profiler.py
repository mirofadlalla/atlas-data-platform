"""Tests for the column profiler (type inference from values, patterns, flags)."""

from pathlib import Path
import sys
import tempfile
import unittest

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.profiling.profiler import ProfileConfig, profile_parquet  # noqa: E402


class TestProfiler(unittest.TestCase):
    def profile(self, select_sql: str, **cfg):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "t.parquet"
            with duckdb.connect() as con:
                con.execute(f"COPY ({select_sql}) TO '{path}' (FORMAT PARQUET)")
            result = profile_parquet(path, "acme", "t", ProfileConfig(**cfg))
        return {c["name"]: c for c in result["columns"]}, result

    def test_infers_types_from_text_values(self):
        cols, result = self.profile(
            """SELECT * FROM (VALUES
                ('1','10.50','2026-01-02','yes','a@x.com','00123'),
                ('2','3.25','2026-02-03','no','b@y.org','00456'),
                ('3','7','2026-03-04','yes','c@z.io','00789'),
                ('4',NULL,'2026-04-05','no','d@w.net','00999')
            ) t(id, amount, day, flag, mail, code)"""
        )
        self.assertEqual(result["row_count"], 4)
        self.assertEqual(cols["id"]["inferred_type"], "BIGINT")
        self.assertEqual(cols["amount"]["inferred_type"], "DECIMAL")
        self.assertEqual(cols["amount"]["scale"], 2)
        self.assertAlmostEqual(cols["amount"]["null_rate"], 0.25)
        self.assertEqual(cols["day"]["inferred_type"], "DATE")
        self.assertEqual(cols["day"]["temporal"]["min"], "2026-01-02")
        self.assertEqual(cols["flag"]["inferred_type"], "BOOLEAN")
        self.assertEqual(cols["code"]["inferred_type"], "VARCHAR")
        self.assertIn("leading_zeros", cols["code"]["flags"])
        self.assertIn("unique_key_candidate", cols["id"]["flags"])
        self.assertIn("id", result["key_candidates"])

    def test_pii_columns_get_no_values(self):
        cols, _ = self.profile(
            "SELECT * FROM (VALUES ('a@x.com'),('b@y.org'),('c@z.io')) t(mail)"
        )
        self.assertIn("pii_hint", cols["mail"]["flags"])
        self.assertIn("email", cols["mail"]["patterns"])
        self.assertNotIn("top_values", cols["mail"])
        self.assertNotIn("samples", cols["mail"])

    def test_day_first_vs_month_first_resolved_from_data(self):
        day_first, _ = self.profile("SELECT * FROM (VALUES ('25/12/2026'),('01/02/2026')) t(d)")
        month_first, _ = self.profile("SELECT * FROM (VALUES ('12/25/2026'),('02/01/2026')) t(d)")
        ambiguous, _ = self.profile("SELECT * FROM (VALUES ('01/02/2026'),('03/04/2026')) t(d)")
        self.assertEqual(day_first["d"]["date_order"], "day_first")
        self.assertEqual(month_first["d"]["date_order"], "month_first")
        self.assertEqual(ambiguous["d"]["date_order"], "ambiguous")
        self.assertIn("ambiguous_date", ambiguous["d"]["flags"])

    def test_a_few_bad_cells_do_not_change_the_type(self):
        values = ",".join(f"('{i}')" for i in range(199)) + ",('n/a')"
        cols, _ = self.profile(f"SELECT * FROM (VALUES {values}) t(n)", parse_threshold=0.99)
        self.assertEqual(cols["n"]["inferred_type"], "BIGINT")
        self.assertAlmostEqual(cols["n"]["parse_rate"], 199 / 200)

    def test_constant_and_mostly_null(self):
        cols, _ = self.profile("SELECT 'x' AS c, CASE WHEN i < 1 THEN 'v' END AS m FROM range(100) r(i)")
        self.assertIn("constant", cols["c"]["flags"])
        self.assertIn("mostly_null", cols["m"]["flags"])

    def test_numeric_stats_and_low_cardinality_top_values(self):
        cols, _ = self.profile(
            "SELECT CAST(i AS VARCHAR) AS n, CASE WHEN i % 2 = 0 THEN 'EGP' ELSE 'USD' END AS cur FROM range(1, 101) r(i)"
        )
        self.assertEqual(cols["n"]["numeric"]["min"], 1.0)
        self.assertEqual(cols["n"]["numeric"]["max"], 100.0)
        self.assertEqual({v["value"] for v in cols["cur"]["top_values"]}, {"EGP", "USD"})
        self.assertIn("currency_code", cols["cur"]["patterns"])


if __name__ == "__main__":
    unittest.main()
