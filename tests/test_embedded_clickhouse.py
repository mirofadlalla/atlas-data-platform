"""The serving layer on a real ClickHouse engine (embedded chdb): DDL, load, swap, gold, grants syntax,
guard-rewritten SQL, and evaluation against independent DuckDB answers. Skipped without chdb."""

from pathlib import Path
import sys
import unittest

import duckdb

TESTS_DIR = Path(__file__).resolve().parent
for p in (str(TESTS_DIR.parent), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from embedded_engines import HAS_CHDB, ChdbClient  # noqa: E402

if HAS_CHDB:
    from serving import ddl  # noqa: E402
    from serving.agent_tools import AtlasTools, TenantContext  # noqa: E402
    from serving.evaluation import generate_questions, run_evaluation  # noqa: E402
    from serving.loader import ServingLoader  # noqa: E402
    from test_serving import TENANT, FakeLog, Fixture  # noqa: E402


@unittest.skipUnless(HAS_CHDB, "chdb is not installed")
class TestOnRealClickHouse(unittest.TestCase):
    DB = None  # set in setUpClass: the physical name is derived from the tenant id

    @classmethod
    def setUpClass(cls):
        Fixture.build()
        cls.DB = ddl.tenant_db(TENANT)
        cls.ch, cls.log = ChdbClient.shared(), FakeLog()
        cls.contracts = dict(Fixture.contracts)
        cls.loader = ServingLoader(
            ch=cls.ch,
            contract_provider=lambda t, d: cls.contracts.get(d),
            output_provider=lambda t, d: {"silver_s3_prefix": f"silver/{d}/", "manifest_s3_key": f"silver/{d}/_m"},
            silver_reader=lambda prefix: Fixture.silver[prefix.split("/")[1]],
            load_log=cls.log, agent_secret="secret", definer="default",
        )
        cls.report = cls.loader.load_tenant(TENANT, list(Fixture.contracts))
        cls.ch.s.query(f"USE {cls.DB}")

    def test_everything_loads_with_correct_row_counts(self):
        self.assertEqual({d.status for d in self.report.datasets}, {"LOADED"}, [d.detail for d in self.report.datasets])
        for name, table in Fixture.silver.items():
            self.assertEqual(self.ch.query(f"SELECT count() FROM {self.DB}.{name}")[1][0][0], table.num_rows, name)

    def test_gold_objects_exist_and_join_views_hide_pii(self):
        names = {r[0] for r in self.ch.query(f"SELECT name FROM system.tables WHERE database = '{self.DB}'")[1]}
        self.assertTrue(set(self.report.rollups) <= names)
        self.assertTrue(set(self.report.views) <= names)
        cols = self.ch.query(f"SELECT * FROM {self.DB}.j_orders__customers LIMIT 1")[0]
        self.assertNotIn("customers__email", cols)
        self.assertIn("customers__country", cols)

    def test_access_statements_are_valid_clickhouse_syntax(self):
        statements = [s for s in self.ch.parsed_only if ddl.agent_user(TENANT) in s]
        self.assertTrue(any(s.startswith("CREATE USER") for s in statements))
        self.assertTrue(any(s.startswith("GRANT SELECT(") for s in statements))
        self.assertTrue(any(s.startswith("CREATE QUOTA") for s in statements))

    def test_unchanged_reload_skips_and_changed_contract_swaps_without_leftovers(self):
        self.assertEqual({d.status for d in self.loader.load_tenant(TENANT, list(Fixture.contracts)).datasets}, {"SKIPPED"})
        original = self.contracts["orders"]
        self.contracts["orders"] = {**original, "contract_hash": "changed"}
        try:
            out = self.loader.load_tenant(TENANT, ["orders"])
        finally:
            self.contracts["orders"] = original
        self.assertEqual(out.datasets[0].status, "LOADED")
        self.assertTrue(any(c.startswith("EXCHANGE TABLES") for c in self.ch.log))
        left = self.ch.query(f"SELECT name FROM system.tables WHERE database = '{self.DB}' AND name LIKE '%__stg'")[1]
        self.assertEqual(left, [])

    def test_evaluation_matches_independent_duckdb_answers(self):
        silver = duckdb.connect()
        for name, table in Fixture.silver.items():
            silver.register(name, table)
        report = run_evaluation(TENANT, generate_questions(Fixture.catalog),
                                lambda sql: self.ch.query(sql)[1], lambda sql: silver.execute(sql).fetchall())
        self.assertGreater(report.total, 10)
        self.assertEqual(report.accuracy, 1.0, [r for r in report.results if not r["passed"]])

    def test_guard_validated_sql_runs_on_clickhouse(self):
        tools = AtlasTools(TenantContext(TENANT), Fixture.catalog, self.ch, audit=lambda e: None)
        for sql in (
            "SELECT status, count() AS n FROM orders GROUP BY status ORDER BY n DESC",
            "SELECT o.order_id, c.country FROM orders o JOIN customers c ON o.customer_id = c.customer_id",
            "WITH big AS (SELECT order_id FROM orders WHERE total_amount > 100) SELECT count() FROM big",
            "SELECT toStartOfMonth(day) m, sum(sum_total_amount) FROM r_orders_daily GROUP BY m ORDER BY m",
            "SELECT order_id FROM orders UNION ALL SELECT customer_id FROM customers",
            "SELECT * FROM j_orders__customers",
            "SELECT order_id FROM `orders` LIMIT 999999",
            "SELECT status, countIf(total_amount > 100) FROM orders GROUP BY status",
        ):
            out = tools.run_sql(sql)
            self.assertTrue(out["ok"], f"{sql} -> {out}")
        self.assertEqual({r[0] for r in tools.sample_values("orders", "status")["rows"]},
                         {"pending", "processing", "shipped", "delivered", "cancelled"})


if __name__ == "__main__":
    unittest.main()
