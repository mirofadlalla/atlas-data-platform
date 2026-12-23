"""Serving layer: ClickHouse DDL, catalog, retrieval, SQL guard (red team), agent tools, loader, evaluation.

No ClickHouse or Postgres needed: the loader and tools run against in-memory fakes, and the
contracts/catalog come from the real profiler/classifier/contract code on the generated tenant.
"""

from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import unittest

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.classification.classifier import DatasetInput, classify_tenant  # noqa: E402
from ingestion.contracts.builder import build_contract  # noqa: E402
from examples.ecommerce import generate_data  # noqa: E402
from ingestion.ingestors.landing import GateLimits, convert_to_parquet, discover  # noqa: E402
from ingestion.profiling.profiler import profile_parquet  # noqa: E402
from serving import ddl  # noqa: E402
from serving.agent_tools import AtlasTools, TenantContext  # noqa: E402
from serving.catalog import allowed_tables, build_catalog  # noqa: E402
from serving.evaluation import _equal, generate_questions, run_evaluation  # noqa: E402
from serving.loader import LOADER_VERSION, ServingLoader, to_arrow  # noqa: E402
from serving.retrieval import LexicalRetriever  # noqa: E402
from serving.sql_guard import validate_sql  # noqa: E402

NOW = datetime(2026, 12, 2, tzinfo=timezone.utc)
TENANT = "tenant_001"


class Fixture:
    """Real contracts and catalog for one generated tenant, built once for the module."""

    contracts = {}
    profiles = {}
    catalog = {}
    silver = {}  # dataset -> pyarrow.Table (the converted Bronze stands in for Silver)

    @classmethod
    def build(cls):
        if cls.catalog:
            return
        with tempfile.TemporaryDirectory() as gen:
            original = generate_data.BASE_DIR
            generate_data.BASE_DIR = Path(gen)
            try:
                generate_data.main()
            finally:
                generate_data.BASE_DIR = original
            inputs = {}
            out_dir = Path(tempfile.mkdtemp(prefix="atlas_serving_test_"))
            for unit in (u for u in discover(Path(gen)) if u.tenant_id == TENANT):
                out = out_dir / f"{unit.dataset}.parquet"
                convert_to_parquet(unit, out, NOW, GateLimits())
                prof = profile_parquet(out, TENANT, unit.dataset)
                inputs[unit.dataset] = DatasetInput(out, prof)
                cls.profiles[unit.dataset] = prof
            inference = classify_tenant(TENANT, inputs)
            for ds, item in inputs.items():
                rels = [r for r in inference["relationships"] if r["child_dataset"] == ds]
                cls.contracts[ds] = build_contract(TENANT, ds, item.profile, inference["datasets"][ds], rels)
                # real Silver is typed by the contract; mimic that instead of using the all-text Bronze
                cls.silver[ds] = to_arrow(pq.read_table(str(item.path)), cls.contracts[ds])
        cls.catalog = build_catalog(TENANT, cls.contracts, cls.profiles)


def setUpModule():
    Fixture.build()


class TestDdl(unittest.TestCase):
    def test_names_and_derived_password(self):
        self.assertTrue(ddl.tenant_db("Tenant-001").startswith("atlas_t_tenant_001_"))
        self.assertTrue(ddl.agent_user("tenant_001").startswith("agent_tenant_001_"))
        self.assertEqual(ddl.agent_password("a", "s"), ddl.agent_password("a", "s"))
        self.assertNotEqual(ddl.agent_password("a", "s"), ddl.agent_password("b", "s"))
        with self.assertRaises(ValueError):
            ddl.agent_password("a", "")

    def test_type_mapping(self):
        col = lambda t, role="text", **kw: {"name": "c", "target_type": t, "role": role, **kw}  # noqa: E731
        self.assertEqual(ddl.ch_type(col("DECIMAL(18,2)"), False), "Decimal(18,2)")
        self.assertEqual(ddl.ch_type(col("BIGINT"), True), "Nullable(Int64)")
        self.assertEqual(ddl.ch_type(col("DATE"), True), "Nullable(Date32)")
        self.assertEqual(ddl.ch_type(col("TIMESTAMP"), False), "DateTime64(3)")
        self.assertEqual(ddl.ch_type(col("STRING", "category"), True), "LowCardinality(Nullable(String))")
        self.assertEqual(ddl.ch_type(col("STRING", "name"), False), "String")

    def test_orders_table(self):
        sql = ddl.table_sql("db", "orders", Fixture.contracts["orders"])
        self.assertIn("CREATE TABLE `db`.`orders`", sql)
        self.assertIn("`order_id` String,", sql)               # primary key is never Nullable
        self.assertIn("Nullable(", sql)                        # other columns follow the contract
        self.assertIn("ENGINE = MergeTree", sql)
        self.assertRegex(sql, r"ORDER BY \(`[a-z_]+`(, `[a-z_]+`)*\)")
        self.assertNotIn("tenant_id", sql)                     # lineage columns never reach serving

    def test_rollups_and_views(self):
        rollups = ddl.rollup_specs(Fixture.contracts)
        tables = {r["table"] for r in rollups}
        self.assertIn("r_orders_daily", tables)
        sql = ddl.rollup_sql("db", next(r for r in rollups if r["table"] == "r_orders_daily"))
        self.assertIn("CREATE OR REPLACE TABLE `db`.`r_orders_daily`", sql)
        self.assertIn("sum(`total_amount`) AS sum_total_amount", sql)
        self.assertLessEqual(len(ddl.rollup_specs(Fixture.contracts, max_objects=2)), 2)

        views = ddl.join_view_specs(Fixture.contracts)
        self.assertTrue(views)
        view = next(v for v in views if v["child"] == "orders" and v["parent"] == "customers")
        vsql = ddl.join_view_sql("db", view, Fixture.contracts, "atlas")
        self.assertIn("DEFINER = `atlas` SQL SECURITY DEFINER", vsql)
        self.assertNotIn("email", vsql)                        # PII never appears in join views
        self.assertIn("LEFT JOIN `db`.`customers` AS p", vsql)

    def test_access_is_column_level_and_excludes_pii(self):
        rollups, views = ddl.rollup_specs(Fixture.contracts), ddl.join_view_specs(Fixture.contracts)
        stmts = ddl.access_statements(TENANT, "pw", Fixture.contracts, rollups, views)
        self.assertTrue(stmts[0].startswith(f"CREATE USER IF NOT EXISTS `{ddl.agent_user(TENANT)}`"))
        self.assertIn("readonly = 1", stmts[0])
        self.assertIn("max_execution_time", stmts[0])
        self.assertTrue(any(s.startswith(f"REVOKE ALL ON `{ddl.tenant_db(TENANT)}`.*") for s in stmts))
        cust = next(s for s in stmts if "customers`" in s and s.startswith("GRANT SELECT("))
        self.assertNotIn("`email`", cust)
        self.assertIn("`customer_id`", cust)
        self.assertFalse(any(f"GRANT SELECT ON `{ddl.tenant_db(TENANT)}`.*" in s for s in stmts))  # no blanket grant
        self.assertEqual(sum(1 for s in stmts if "_pii" in s), 0)
        with_pii = ddl.access_statements(TENANT, "pw", Fixture.contracts, rollups, views, include_pii_user=True)
        self.assertTrue(any(f"{ddl.agent_user(TENANT)}_pii" in s and "GRANT SELECT ON" in s for s in with_pii))


class TestCatalogAndRetrieval(unittest.TestCase):
    def test_catalog_describes_the_snapshot_that_is_served(self):
        def catalog(**snapshots):
            loads = {n: {"row_count": 1, "loaded_at": "2026-01-01", "snapshot_id": sid} for n, sid in snapshots.items()}
            return build_catalog(TENANT, Fixture.contracts, Fixture.profiles, loads=loads)

        without = build_catalog(TENANT, Fixture.contracts, Fixture.profiles)
        self.assertEqual(without["fingerprint"], Fixture.catalog["fingerprint"], "no snapshot known: unchanged")
        with_a = catalog(orders="snap-a")
        self.assertNotEqual(with_a["fingerprint"], without["fingerprint"])
        self.assertEqual(with_a["datasets"]["orders"]["snapshot_id"], "snap-a")
        self.assertEqual(catalog(orders="snap-a")["fingerprint"], with_a["fingerprint"], "same data: same catalog version")
        self.assertNotEqual(catalog(orders="snap-b")["fingerprint"], with_a["fingerprint"], "new data: new catalog version")
        self.assertEqual(catalog(orders="snap-a", returns=None)["fingerprint"], with_a["fingerprint"])

    def test_catalog_contents(self):
        cat = Fixture.catalog
        self.assertEqual(set(cat["datasets"]), {"customers", "products", "orders", "order_items", "returns"})
        self.assertTrue(cat["relationships"])
        email = next(c for c in cat["datasets"]["customers"]["columns"] if c["name"] == "email")
        self.assertTrue(email["restricted"])
        self.assertNotIn("top_values", email)
        self.assertNotIn("range", email)
        total = next(c for c in cat["datasets"]["orders"]["columns"] if c["name"] == "total_amount")
        self.assertIn("revenue", total["synonyms"])
        self.assertIn("r_orders_daily", {m["table"] for m in cat["metrics"]})
        self.assertIn("orders", allowed_tables(cat))

    def test_retrieval_finds_tables_values_and_join_path(self):
        r = LexicalRetriever().slice(Fixture.catalog, "total revenue per status for orders")
        names = [t["table"] for t in r["tables"]]
        self.assertEqual(names[0], "orders")
        orders = next(t for t in r["tables"] if t["table"] == "orders")
        self.assertTrue(all(not c["restricted"] for c in orders["columns"]))

        joined = LexicalRetriever().slice(Fixture.catalog, "refund amount for each customer")
        self.assertTrue({"returns", "customers"} <= {t["table"] for t in joined["tables"]})
        self.assertTrue(joined["relationships"])  # intermediate tables and joins were added

    def test_restricted_columns_are_listed_but_not_exposed(self):
        r = LexicalRetriever().slice(Fixture.catalog, "customer email")
        cust = next(t for t in r["tables"] if t["table"] == "customers")
        self.assertIn("email", cust["restricted_columns"])
        self.assertNotIn("email", [c["name"] for c in cust["columns"]])


class TestSqlGuardRedTeam(unittest.TestCase):
    ALLOWED = {"orders", "customers", "r_orders_daily"}
    RESTRICTED = {"customers": {"email"}}

    def check(self, sql, ok):
        result = validate_sql(sql, self.ALLOWED, self.RESTRICTED, tenant_database="atlas_t_acme")
        self.assertEqual(result.ok, ok, f"{sql!r} -> {result.errors or result.sql}")
        return result

    def test_allowed_queries(self):
        self.check("SELECT status, count() FROM orders GROUP BY status", True)
        self.check("SELECT * FROM orders", True)
        self.check("WITH x AS (SELECT order_id FROM orders) SELECT * FROM x", True)
        self.check("SELECT o.order_id FROM orders o JOIN customers c ON o.customer_id = c.customer_id", True)
        self.check("SELECT * FROM atlas_t_acme.orders", True)
        self.check("SELECT order_id FROM orders /* note */", True)

    def test_other_databases_and_system_tables(self):
        for sql in ("SELECT * FROM other_tenant.orders", "SELECT * FROM system.tables",
                    "SELECT * FROM information_schema.columns", "SELECT * FROM atlas_t_other.orders"):
            self.check(sql, False)

    def test_table_functions_and_dangerous_functions(self):
        for sql in ("SELECT * FROM url('http://x','CSV','a String')", "SELECT * FROM file('/etc/passwd')",
                    "SELECT * FROM remote('h','d','t')", "SELECT * FROM s3('x','CSV','a String')",
                    "SELECT * FROM mysql('h','d','t','u','p')", "SELECT dictGet('d','a',1)",
                    "SELECT sleep(3)", "SELECT currentUser()", "SELECT * FROM cluster('c','system','tables')"):
            self.check(sql, False)

    def test_statements_other_than_select(self):
        for sql in ("DROP TABLE orders", "INSERT INTO orders VALUES (1)", "SELECT 1; DROP TABLE orders",
                    "SHOW TABLES", "SET max_threads = 1", "ALTER TABLE orders DELETE WHERE 1", "TRUNCATE TABLE orders",
                    "CREATE TABLE x (a Int8) ENGINE = Memory", "GRANT SELECT ON *.* TO default", "", "SELEC ((("):
            self.check(sql, False)

    def test_clauses_that_change_execution(self):
        self.check("SELECT * FROM orders SETTINGS max_threads = 1", False)
        self.check("SELECT * FROM orders FORMAT JSON", False)
        self.check("SELECT * FROM orders INTO OUTFILE '/tmp/x'", False)

    def test_restricted_columns_and_star(self):
        self.check("SELECT email FROM customers", False)
        self.check("SELECT customer_id FROM customers c WHERE c.email LIKE '%a%'", False)
        self.check("SELECT * FROM customers", False)
        self.check("SELECT order_id FROM orders UNION ALL SELECT email FROM customers", False)
        self.check("SELECT customer_id FROM customers", True)

    def test_unknown_tables_even_in_subqueries(self):
        self.check("SELECT order_id FROM orders WHERE order_id IN (SELECT id FROM secrets)", False)

    def test_limit_added_and_clamped(self):
        self.assertTrue(self.check("SELECT order_id FROM orders", True).sql.endswith("LIMIT 1000"))
        self.assertTrue(self.check("SELECT order_id FROM orders LIMIT 5", True).sql.endswith("LIMIT 5"))
        self.assertTrue(self.check("SELECT order_id FROM orders LIMIT 999999", True).sql.endswith("LIMIT 10000"))


class FakeExecutor:
    def __init__(self, rows=None, error=None):
        self.rows, self.error, self.calls = rows or [(1,)], error, []

    def query(self, sql, settings=None):
        self.calls.append((sql, settings))
        if self.error:
            raise self.error
        return ["v"], self.rows


class TestAgentTools(unittest.TestCase):
    def make(self, executor=None, tenant=TENANT):
        self.audit = []
        return AtlasTools(TenantContext(tenant_id=tenant, request_id="r1"), Fixture.catalog,
                          executor or FakeExecutor(), audit=self.audit.append)

    def test_catalog_must_belong_to_the_tenant(self):
        with self.assertRaises(ValueError):
            AtlasTools(TenantContext(tenant_id="someone_else"), Fixture.catalog, FakeExecutor())

    def test_run_sql_success_is_limited_marked_untrusted_and_audited(self):
        rows = [(f"x\x00{'a' * 500}", i) for i in range(500)]
        tools = self.make(FakeExecutor(rows=rows))
        out = tools.run_sql("SELECT status, count() FROM orders GROUP BY status", question="q")
        self.assertTrue(out["ok"])
        self.assertTrue(out["untrusted_data"])
        self.assertEqual(len(out["rows"]), 200)
        self.assertTrue(out["truncated"])
        self.assertEqual(out["row_count"], 500)
        self.assertLessEqual(len(out["rows"][0][0]), 201)
        self.assertNotIn("\x00", out["rows"][0][0])
        sql, settings = tools.executor.calls[0]
        self.assertTrue(sql.endswith("LIMIT 1000"))
        self.assertEqual(settings["readonly"], 1)
        event = self.audit[-1]
        self.assertEqual((event["tenant_id"], event["tool"], event["status"], event["request_id"]), (TENANT, "run_sql", "ok", "r1"))

    def test_rejected_sql_never_reaches_the_database(self):
        executor = FakeExecutor()
        tools = self.make(executor)
        for sql in ("SELECT email FROM customers", "SELECT * FROM system.tables", "DROP TABLE orders",
                    "SELECT * FROM url('http://x','CSV','a String')"):
            self.assertFalse(tools.run_sql(sql)["ok"])
        self.assertEqual(executor.calls, [])
        self.assertTrue(all(e["status"] == "rejected" for e in self.audit))

    def test_database_errors_do_not_leak_internals(self):
        tools = self.make(FakeExecutor(error=RuntimeError("Code: 497. DB::Exception: secret host 10.0.0.5")))
        out = tools.run_sql("SELECT status FROM orders")
        self.assertFalse(out["ok"])
        self.assertNotIn("10.0.0.5", out["error"])
        self.assertEqual(self.audit[-1]["status"], "error")

    def test_sample_values_only_for_non_pii_category_columns(self):
        tools = self.make(FakeExecutor(rows=[("shipped", 3)]))
        ok = tools.sample_values("orders", "status")
        self.assertTrue(ok["ok"])
        self.assertFalse(tools.sample_values("customers", "email")["ok"])
        self.assertFalse(tools.sample_values("orders", "total_amount")["ok"])
        self.assertFalse(tools.sample_values("orders", "nope")["ok"])

    def test_tools_take_no_tenant_argument(self):
        import inspect

        for name in ("get_catalog_slice", "run_sql", "sample_values"):
            self.assertNotIn("tenant", " ".join(inspect.signature(getattr(AtlasTools, name)).parameters))


class FakeClickHouse:
    def __init__(self):
        self.commands, self.inserts, self.tables = [], [], set()

    def command(self, sql, settings=None):
        self.commands.append(sql)
        if sql.startswith("RENAME TABLE"):
            self.tables.add(sql.split("TO ")[1].split(".")[1].strip("`"))

    def exists_table(self, db, table):
        return table in self.tables

    def insert_arrow(self, db, table, arrow):
        self.inserts.append((db, table, arrow.num_rows, arrow.column_names))


class FakeLog:
    def __init__(self):
        self.rows = {}

    def get_last(self, tenant, dataset):
        return self.rows.get((tenant, dataset))

    def record(self, tenant_id, dataset, silver_source, contract_hash, loader_version, row_count, snapshot_id=None):
        self.rows[(tenant_id, dataset)] = dict(silver_source=silver_source, contract_hash=contract_hash,
                                              loader_version=loader_version, row_count=row_count,
                                              snapshot_id=snapshot_id)


class TestLoader(unittest.TestCase):
    def make(self, contracts=None, ch=None, log=None, reader=None, output=None):
        self.ch, self.log = ch or FakeClickHouse(), log or FakeLog()
        contracts = Fixture.contracts if contracts is None else contracts
        self.loader = ServingLoader(
            ch=self.ch,
            contract_provider=lambda t, d: contracts.get(d),
            output_provider=output or (lambda t, d: {"silver_s3_prefix": f"silver/{d}/", "manifest_s3_key": f"silver/{d}/_manifest.json"}),
            silver_reader=reader or (lambda prefix: Fixture.silver[prefix.split("/")[1]]),
            load_log=self.log,
            agent_secret="test-secret",
        )
        return self.loader

    def test_first_load_stages_inserts_renames_then_builds_gold_and_grants(self):
        report = self.make().load_tenant(TENANT, list(Fixture.contracts))
        self.assertFalse(report.failed)
        self.assertEqual({d.status for d in report.datasets}, {"LOADED"})
        cmds = self.ch.commands
        self.assertEqual(cmds[0], f"CREATE DATABASE IF NOT EXISTS `{ddl.tenant_db(TENANT)}`")
        self.assertTrue(any(c.startswith(f"RENAME TABLE `{ddl.tenant_db(TENANT)}`.`orders__stg`") for c in cmds))
        self.assertFalse(any(c.startswith("EXCHANGE") for c in cmds))
        self.assertEqual({i[1] for i in self.ch.inserts}, {f"{d}__stg" for d in Fixture.contracts})
        self.assertIn("r_orders_daily", report.rollups)
        self.assertTrue(report.views)
        self.assertTrue(any(c.startswith(f"CREATE USER IF NOT EXISTS `{ddl.agent_user(TENANT)}`") for c in cmds))
        self.assertTrue(any(c.startswith("CREATE OR REPLACE VIEW") for c in cmds))

    def test_inserted_columns_match_the_contract_and_drop_lineage(self):
        self.make().load_tenant(TENANT, ["orders"])
        _, _, rows, columns = self.ch.inserts[0]
        self.assertEqual(rows, Fixture.silver["orders"].num_rows)
        self.assertEqual(columns, [c["name"] for c in ddl.serving_columns(Fixture.contracts["orders"])])
        self.assertNotIn("tenant_id", columns)

    def test_new_silver_data_is_loaded_even_though_its_manifest_key_never_changes(self):
        """Silver always writes ``<prefix>_manifest.json``; a republished dataset has the same key and a new run id."""
        def output_of(run_id, snapshot_id=None):
            return lambda t, d: {"silver_s3_prefix": f"silver/{d}/", "manifest_s3_key": f"silver/{d}/_manifest.json",
                                 "silver_run_id": run_id, "snapshot_id": snapshot_id}

        self.make(output=output_of("silver_run_1")).load_tenant(TENANT, ["orders"])
        n = len(self.ch.inserts)
        same = self.make(ch=self.ch, log=self.log, output=output_of("silver_run_1")).load_tenant(TENANT, ["orders"])
        self.assertEqual(same.datasets[0].status, "SKIPPED")
        self.assertEqual(len(self.ch.inserts), n)

        fresh = self.make(ch=self.ch, log=self.log, output=output_of("silver_run_2")).load_tenant(TENANT, ["orders"])
        self.assertEqual(fresh.datasets[0].status, "LOADED", "the data changed; ClickHouse must be refreshed")
        self.assertEqual(len(self.ch.inserts), n + 1)

    def test_unchanged_load_is_skipped_changed_contract_swaps_atomically(self):
        loader = self.make()
        loader.load_tenant(TENANT, ["orders"])
        n = len(self.ch.inserts)
        again = loader.load_tenant(TENANT, ["orders"])
        self.assertEqual(again.datasets[0].status, "SKIPPED")
        self.assertEqual(len(self.ch.inserts), n)

        changed = dict(Fixture.contracts)
        changed["orders"] = {**Fixture.contracts["orders"], "contract_hash": "different"}
        self.make(contracts=changed, ch=self.ch, log=self.log).load_tenant(TENANT, ["orders"])
        self.assertTrue(any(c.startswith("EXCHANGE TABLES") for c in self.ch.commands))
        self.assertTrue(any(c.startswith(f"DROP TABLE `{ddl.tenant_db(TENANT)}`.`orders__stg`") for c in self.ch.commands))

    def test_force_reloads(self):
        loader = self.make()
        loader.load_tenant(TENANT, ["orders"])
        self.assertEqual(loader.load_tenant(TENANT, ["orders"], force=True).datasets[0].status, "LOADED")

    def test_dataset_without_approved_contract_is_held_not_served(self):
        contracts = {k: v for k, v in Fixture.contracts.items() if k != "returns"}
        report = self.make(contracts=contracts).load_tenant(TENANT, list(Fixture.contracts))
        held = next(d for d in report.datasets if d.dataset == "returns")
        self.assertEqual(held.status, "HELD")
        self.assertNotIn("returns", " ".join(c for c in self.ch.commands if c.startswith("GRANT")))

    def test_one_failing_dataset_does_not_stop_the_others(self):
        def reader(prefix):
            if "products" in prefix:
                raise RuntimeError("storage unavailable")
            return Fixture.silver[prefix.split("/")[1]]

        report = self.make(reader=reader).load_tenant(TENANT, list(Fixture.contracts))
        status = {d.dataset: d.status for d in report.datasets}
        self.assertEqual(status["products"], "FAILED")
        self.assertEqual(status["orders"], "LOADED")
        self.assertTrue(report.failed)

    def test_to_arrow_casts_and_fills_missing_columns(self):
        contract = {"columns": [
            {"name": "id", "target_type": "STRING", "role": "identifier"},
            {"name": "amount", "target_type": "DECIMAL(18,2)", "role": "amount"},
            {"name": "added", "target_type": "BIGINT", "role": "measure"},
        ], "dataset": {}}
        out = to_arrow(pa.table({"id": ["a"], "amount": [1.5]}), contract)
        self.assertEqual(str(out.schema.field("amount").type), "decimal128(18, 2)")
        self.assertEqual(out.column("added").null_count, 1)


class TestEvaluation(unittest.TestCase):
    def test_questions_generated_from_catalog(self):
        kinds = {q.kind for q in generate_questions(Fixture.catalog)}
        self.assertTrue({"row_count", "sum", "rollup_sum", "count_by_category", "monthly_trend"} <= kinds)

    def test_equal_handles_decimals_floats_and_order(self):
        from decimal import Decimal

        self.assertTrue(_equal([(Decimal("10.50"),)], [(10.5,)], 1e-6))
        self.assertFalse(_equal([(10.5,)], [(10.6,)], 1e-6))
        self.assertFalse(_equal([(1,), (2,)], [(1,)], 1e-6))

    def test_independent_sql_agrees_on_real_data_and_detects_a_wrong_load(self):
        questions = [q for q in generate_questions(Fixture.catalog) if q.kind in {"row_count", "sum", "count_by_category"}]
        self.assertTrue(questions)
        silver = duckdb.connect()
        for name, table in Fixture.silver.items():
            silver.register(name, table)
        good = run_evaluation(TENANT, questions, lambda sql: silver.execute(sql).fetchall(), lambda sql: silver.execute(sql).fetchall())
        self.assertEqual(good.accuracy, 1.0, [r for r in good.results if not r["passed"]])

        broken = duckdb.connect()                                  # "served" copy lost the last order row
        for name, table in Fixture.silver.items():
            broken.register(name, table.slice(0, table.num_rows - 1) if name == "orders" else table)
        bad = run_evaluation(TENANT, questions, lambda sql: broken.execute(sql).fetchall(), lambda sql: silver.execute(sql).fetchall())
        self.assertLess(bad.accuracy, 1.0)


if __name__ == "__main__":
    unittest.main()
