"""Alembic migrations of the metadata database, checked against a real PostgreSQL (bundled pgserver)."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR), str(PROJECT_ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

from embedded_engines import HAS_PGSERVER  # noqa: E402

BASELINE_FILE = PROJECT_ROOT / "migrations" / "versions" / "0001_baseline_metadata_schema.py"
GOLDEN = TESTS_DIR / "fixtures" / "metadata_schema_baseline.json"


def _baseline_sql() -> str:
    spec = importlib.util.spec_from_file_location("baseline_0001", BASELINE_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.BASELINE_SQL


def head_revision() -> str:
    import migrate_metadata
    from alembic.script import ScriptDirectory

    return ScriptDirectory.from_config(migrate_metadata.alembic_config()).get_current_head()


@unittest.skipUnless(HAS_PGSERVER, "pgserver is not installed")
class TestMetadataMigrations(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import pgserver

        cls.pg = pgserver.get_server(tempfile.mkdtemp(prefix="pg_mig_"), cleanup_mode="delete")
        cls.host = cls.pg.get_uri().split("host=")[1]
        cls.counter = 0

    @classmethod
    def tearDownClass(cls):
        cls.pg.cleanup()

    def setUp(self):
        import psycopg

        type(self).counter += 1
        self.db = f"mig_{type(self).counter}"
        with psycopg.connect(host=self.host, dbname="postgres", user="postgres", autocommit=True) as c:
            c.execute(f"CREATE DATABASE {self.db}")
        self.env = {
            "POSTGRES_HOST": self.host, "POSTGRES_PORT": "5432", "POSTGRES_DB": self.db,
            "POSTGRES_USER": "postgres", "POSTGRES_PASSWORD": "",
        }
        patcher = mock.patch.dict(os.environ, self.env)
        patcher.start()
        self.addCleanup(patcher.stop)

    # helpers -------------------------------------------------------------------------------
    def connect(self):
        import psycopg

        return psycopg.connect(host=self.host, dbname=self.db, user="postgres")

    def snapshot(self):
        from schema_snapshot import snapshot

        with self.connect() as c:
            return snapshot(c)

    def revision(self):
        with self.connect() as c, c.cursor() as cur:
            cur.execute("SELECT version_num FROM alembic_version")
            return [r[0] for r in cur.fetchall()]

    def golden(self):
        return json.loads(GOLDEN.read_text())

    # tests ---------------------------------------------------------------------------------
    def test_fresh_database_gets_exactly_the_schema_the_old_ddl_produced(self):
        import migrate_metadata

        migrate_metadata.upgrade("0001")
        self.assertEqual(self.snapshot(), self.golden())
        self.assertEqual(self.revision(), ["0001"])

    def test_database_created_by_the_old_ddl_upgrades_in_place_and_keeps_its_data(self):
        import migrate_metadata

        with self.connect() as c:   # the state of every deployment that predates Alembic
            c.execute(_baseline_sql())
            c.execute(
                "INSERT INTO ingestion_manifest (tenant_id, dataset, source_file, checksum, status) "
                "VALUES ('acme', 'orders', 'o.csv', 'abc', 'SUCCESS')"
            )
        with self.connect() as c, c.cursor() as cur:
            cur.execute("SELECT to_regclass('alembic_version')")
            self.assertIsNone(cur.fetchone()[0])

        migrate_metadata.upgrade("0001")

        self.assertEqual(self.snapshot(), self.golden())
        with self.connect() as c, c.cursor() as cur:
            cur.execute("SELECT tenant_id, dataset, checksum FROM ingestion_manifest")
            self.assertEqual(cur.fetchall(), [("acme", "orders", "abc")])

    def test_upgrade_is_repeatable(self):
        import migrate_metadata

        for _ in range(3):
            migrate_metadata.upgrade("head")
        self.assertEqual(self.revision(), [head_revision()])
        first = self.snapshot()
        migrate_metadata.upgrade("head")
        self.assertEqual(self.snapshot(), first)

    def test_ensure_manifest_table_still_works_and_migrates(self):
        import init_metadata

        init_metadata.ensure_manifest_table()
        init_metadata.ensure_manifest_table()
        self.assertEqual(self.revision(), [head_revision()])
        self.assertTrue({"tenants", "upload_artifacts", "dataset_snapshots"} <= set(self.snapshot()["columns"]))

    def test_concurrent_upgrades_from_several_processes_do_not_collide(self):
        env = {**os.environ, "PYTHONPATH": str(PROJECT_ROOT)}
        procs = [
            subprocess.Popen(
                [sys.executable, str(PROJECT_ROOT / "scripts" / "migrate_metadata.py"), "--revision", "head"],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            for _ in range(5)
        ]
        results = [(p.wait(timeout=120), p.stderr.read()) for p in procs]
        for code, err in results:
            self.assertEqual(code, 0, err[-600:])
        self.assertEqual(self.revision(), [head_revision()])

    def test_downgrading_the_identity_model_restores_the_old_schema_exactly(self):
        import migrate_metadata
        from alembic import command

        migrate_metadata.upgrade("head")
        self.assertNotEqual(self.snapshot(), self.golden())
        command.downgrade(migrate_metadata.alembic_config(), "0001")
        self.assertEqual(self.snapshot(), self.golden())
        migrate_metadata.upgrade("head")   # and forward again
        self.assertEqual(self.revision(), [head_revision()])

    def test_the_baseline_refuses_to_downgrade(self):
        import migrate_metadata
        from alembic import command

        migrate_metadata.upgrade("0001")
        with self.assertRaises(NotImplementedError):
            command.downgrade(migrate_metadata.alembic_config(), "base")
        self.assertEqual(self.snapshot(), self.golden())   # nothing was dropped


class TestMigrationScripts(unittest.TestCase):
    def test_there_is_exactly_one_head(self):
        import migrate_metadata
        from alembic.script import ScriptDirectory

        heads = ScriptDirectory.from_config(migrate_metadata.alembic_config()).get_heads()
        self.assertEqual(len(heads), 1, f"migration branches must be merged: {heads}")

    def test_driver_follows_the_sqlalchemy_generation(self):
        import sqlalchemy

        spec = importlib.util.spec_from_file_location("env_probe", PROJECT_ROOT / "migrations" / "env.py")
        source = (PROJECT_ROOT / "migrations" / "env.py").read_text()
        namespace = {}
        # execute only the pure helpers (the file runs migrations at import time)
        helpers = source[source.index("def driver_name"):source.index("def run_migrations_online")]
        exec("import os, sqlalchemy\nfrom sqlalchemy.engine import URL\n" + helpers, namespace)
        expected = "postgresql+psycopg" if int(sqlalchemy.__version__.split(".")[0]) >= 2 else "postgresql+psycopg2"
        self.assertEqual(namespace["driver_name"](), expected)
        with mock.patch.dict(os.environ, {"POSTGRES_PASSWORD": "pw", "POSTGRES_HOST": "db", "POSTGRES_DB": "m"}):
            url = namespace["database_url"]()
        self.assertEqual((url.host, url.database, url.password), ("db", "m", "pw"))
        self.assertIsNotNone(spec)


if __name__ == "__main__":
    unittest.main()
