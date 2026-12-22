"""Metadata, ingestion, profiling, classification, contracts, catalog and audit against a real PostgreSQL
(bundled pgserver). Skipped without pgserver."""

import json
import os
from pathlib import Path
import shutil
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


class FileS3:
    """S3 stand-in backed by a temp directory, so uploaded Bronze files can be downloaded again."""

    def __init__(self):
        self.root = tempfile.mkdtemp(prefix="s3_")

    def upload_file(self, path, bucket, key):
        dst = os.path.join(self.root, key)
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy(path, dst)

    def download_file(self, bucket, key, path):
        shutil.copy(os.path.join(self.root, key), path)


@unittest.skipUnless(HAS_PGSERVER, "pgserver is not installed")
class TestOnRealPostgres(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import pgserver

        cls.pg = pgserver.get_server(tempfile.mkdtemp(prefix="pg_"), cleanup_mode="delete")
        cls.env = mock.patch.dict(os.environ, {
            "POSTGRES_HOST": cls.pg.get_uri().split("host=")[1], "POSTGRES_PORT": "5432", "POSTGRES_DB": "postgres",
            "POSTGRES_USER": "postgres", "POSTGRES_PASSWORD": "", "MINIO_ROOT_USER": "x", "MINIO_ROOT_PASSWORD": "y",
        })
        cls.env.start()
        import init_metadata as im

        cls.im = im
        im.ensure_manifest_table()

    @classmethod
    def tearDownClass(cls):
        cls.env.stop()
        cls.pg.cleanup()

    def test_ddl_is_rerunnable_and_creates_every_table(self):
        self.im.ensure_manifest_table()
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'")
            tables = {r[0] for r in cur.fetchall()}
        for name in ("dataset_profiles", "schema_inference_runs", "dataset_contracts", "serving_loads",
                     "tenant_catalogs", "agent_query_audit", "ingestion_manifest"):
            self.assertIn(name, tables)

    def test_contract_versions_and_the_one_approved_rule(self):
        im, doc = self.im, json.dumps({"contract_hash": "h"})
        v1 = im.insert_contract("t1", "d", "approved", doc, "h1", "[]", "[]")
        v2 = im.insert_contract("t1", "d", "proposed", doc, "h2", "[]", "[]")
        self.assertEqual((v1, v2, im.get_approved_contract("t1", "d")["version"]), (1, 2, 1))
        self.assertTrue(im.approve_contract("t1", "d", v2, "omar"))
        self.assertEqual(im.get_approved_contract("t1", "d")["version"], 2)
        self.assertFalse(im.approve_contract("t1", "d", v1, "omar"))  # v1 is deprecated, not proposed
        with self.assertRaises(Exception) as ctx:
            with im.get_connection() as c, c.cursor() as cur:
                cur.execute("INSERT INTO dataset_contracts (tenant_id, dataset, version, status, contract_hash, contract_json) "
                            "VALUES ('t1', 'd', 9, 'approved', 'z', '{}'::jsonb)")
        self.assertEqual(type(ctx.exception).__name__, "UniqueViolation")
        v3 = im.insert_contract("t1", "d", "approved", doc, "h3", "[]", "[]")
        self.assertEqual(im.get_approved_contract("t1", "d")["version"], v3)

    def assert_identity(self, artifacts, snapshots, run):
        """Every ingested file has an artifact, every manifest row links to it, every dataset has a snapshot."""
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute("SELECT count(*) FROM upload_artifacts")
            self.assertEqual(cur.fetchone()[0], artifacts)
            cur.execute("SELECT count(*) FROM ingestion_manifest WHERE artifact_id IS NULL")
            self.assertEqual(cur.fetchone()[0], 0)
            cur.execute("SELECT count(*) FROM dataset_snapshots")
            self.assertEqual(cur.fetchone()[0], snapshots)
            cur.execute("SELECT count(*) FROM snapshot_artifacts")
            self.assertEqual(cur.fetchone()[0], snapshots)   # one artifact per snapshot here
            if run:
                cur.execute("SELECT count(*) FROM dataset_snapshots WHERE ingestion_run_id = %s", (run,))
                self.assertEqual(cur.fetchone()[0], snapshots)

    def test_full_flow_ingest_profile_classify_contract_catalog_audit(self):
        import build_catalog as bc
        import classify_bronze as cb
        import ingest_bronze as ib
        import resolve_contracts as rc
        from examples.ecommerce import generate_data
        from serving.agent_tools import AtlasTools, TenantContext

        im, s3 = self.im, FileS3()
        with tempfile.TemporaryDirectory() as gen:
            original = generate_data.BASE_DIR
            generate_data.BASE_DIR = Path(gen)
            try:
                generate_data.main()
            finally:
                generate_data.BASE_DIR = original
            with mock.patch.object(ib, "get_s3_client", lambda: s3), \
                    mock.patch.object(ib, "ensure_bucket_exists", lambda *a, **k: None), \
                    mock.patch.object(ib, "TEMP_DIR", Path(tempfile.mkdtemp())), \
                    mock.patch.object(cb, "get_s3_client", lambda: s3):
                ib.main(run_id="pg_run_1", data_dir=Path(gen))
                self.assertEqual(im.list_tenants(), ["tenant_001", "tenant_002", "tenant_003"])
                with im.get_connection() as c, c.cursor() as cur:
                    cur.execute("SELECT count(*), count(DISTINCT tenant_id) FROM dataset_profiles")
                    self.assertEqual(cur.fetchone(), (15, 3))
                self.assert_identity(artifacts=15, snapshots=15, run="pg_run_1")

                ib.main(run_id="pg_run_2", data_dir=Path(gen))  # unchanged files are skipped by checksum
                with im.get_connection() as c, c.cursor() as cur:
                    cur.execute("SELECT outcome, count(*) FROM ingestion_run_files WHERE run_id = 'pg_run_2' GROUP BY 1")
                    self.assertEqual(cur.fetchall(), [("SKIPPED", 15)])
                self.assert_identity(artifacts=15, snapshots=15, run="pg_run_1")   # nothing new: same content, same snapshots

                for tenant in im.list_tenants():
                    cb.main(tenant)
                    first = rc.resolve(tenant)
                    self.assertTrue(all("proposed" in m for m in first.values()), first)
                    for dataset in sorted(im.list_contracts_by_status(tenant, "proposed")):
                        rc.approve(tenant, dataset, "tester")
                    self.assertTrue(all(m.startswith("unchanged") for m in rc.resolve(tenant).values()))
                    bc.build_and_store(tenant)

                # changed content for an existing dataset: a new artifact and a new snapshot of the same dataset
                orders = Path(gen) / "tenant_id=tenant_001" / "orders.csv"
                if not orders.exists():
                    orders = Path(gen) / "tenant_001" / "orders.csv"
                text = orders.read_bytes().decode("utf-8")
                eol = "\r\n" if "\r\n" in text else "\n"   # keep the file's own line endings
                last_row = text.rstrip("\r\n").split(eol)[-1]
                orders.write_bytes((text.rstrip("\r\n") + eol + last_row + eol).encode("utf-8"))
                ib.main(run_id="pg_run_3", data_dir=Path(gen))
                self.assert_identity(artifacts=16, snapshots=16, run=None)
                with im.get_connection() as c, c.cursor() as cur:
                    cur.execute(
                        "SELECT count(DISTINCT d.id), count(DISTINCT s.id), count(DISTINCT a.id) "
                        "FROM logical_datasets d JOIN tenants t ON t.id = d.tenant_uuid "
                        "JOIN dataset_snapshots s ON s.logical_dataset_id = d.id "
                        "JOIN upload_artifacts a ON a.logical_dataset_id = d.id "
                        "WHERE t.external_id = 'tenant_001' AND d.name = 'orders'")
                    self.assertEqual(cur.fetchone(), (1, 2, 2))   # one logical dataset, two snapshots, two artifacts

        extra = [c["name"] for c in im.get_approved_contract("tenant_003", "orders")["contract"]["columns"]]
        self.assertTrue({"currency", "sales_channel", "source_updated_at"} <= set(extra))  # schema evolution carried

        catalog = im.get_latest_catalog("tenant_001")
        self.assertEqual(im.record_catalog("tenant_001", catalog["fingerprint"], json.dumps(catalog)), 1)  # unchanged: same version

        im.record_serving_load("tenant_001", "orders", "silver/x", "h1", 1, 100)
        self.assertEqual(im.get_last_serving_load("tenant_001", "orders")["row_count"], 100)

        class Executor:
            def query(self, sql, settings=None):
                return ["v"], [(1,)]

        tools = AtlasTools(TenantContext("tenant_001", request_id="rq"), catalog, Executor(), audit=im.record_agent_audit)
        tools.run_sql("SELECT status, count() FROM orders GROUP BY status")
        tools.run_sql("SELECT email FROM customers")
        with im.get_connection() as c, c.cursor() as cur:
            cur.execute("SELECT status, row_count FROM agent_query_audit WHERE tenant_id = 'tenant_001' ORDER BY id")
            self.assertEqual(cur.fetchall(), [("ok", 1), ("rejected", 0)])


@unittest.skipUnless(HAS_PGSERVER, "pgserver is not installed")
class TestScrubProfilesOnRealPostgres(unittest.TestCase):
    """scripts/scrub_profiles.py against real JSONB rows (the unit tests only cover its pure helpers)."""

    @classmethod
    def setUpClass(cls):
        import pgserver

        cls.pg = pgserver.get_server(tempfile.mkdtemp(prefix="pg_scrub_"), cleanup_mode="delete")
        cls.env = mock.patch.dict(os.environ, {
            "POSTGRES_HOST": cls.pg.get_uri().split("host=")[1], "POSTGRES_PORT": "5432", "POSTGRES_DB": "postgres",
            "POSTGRES_USER": "postgres", "POSTGRES_PASSWORD": "",
        })
        cls.env.start()
        import init_metadata as im
        import scrub_profiles

        cls.im, cls.scrub = im, scrub_profiles
        im.ensure_manifest_table()

    @classmethod
    def tearDownClass(cls):
        cls.env.stop()
        cls.pg.cleanup()

    def run_script(self, *args):
        import contextlib
        import io

        out = io.StringIO()
        with mock.patch.object(sys, "argv", ["scrub_profiles.py", *args]), contextlib.redirect_stdout(out):
            self.assertEqual(self.scrub.main(), 0)
        return out.getvalue()

    def stored_profile(self, profile_id):
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute("SELECT profile_json FROM dataset_profiles WHERE id = %s", (profile_id,))
            return cur.fetchone()[0]

    def test_scrub_rewrites_stored_profiles_and_reports_risky_contracts(self):
        legacy = {"profile_version": 1, "columns": [
            {"name": "status", "inferred_type": "VARCHAR", "distinct_count": 2, "flags": [],
             "top_values": [{"value": "paid", "count": 5}]},
            {"name": "first_name", "inferred_type": "VARCHAR", "distinct_count": 2, "flags": [],
             "top_values": [{"value": "Mona", "count": 5}], "samples": ["Mona", "Omar"]},
        ]}
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute(
                "INSERT INTO ingestion_manifest (tenant_id, dataset, source_file, checksum, status) "
                "VALUES ('acme', 'customers', 'c.csv', 'sum1', 'SUCCESS') RETURNING id")
            manifest_id = cur.fetchone()[0]
        self.im.record_profile("acme", "customers", manifest_id, "sum1", 1, 10, 2, json.dumps(legacy))
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute("SELECT id FROM dataset_profiles WHERE tenant_id = 'acme'")
            profile_id = cur.fetchone()[0]
        contract = {"rules": [{"type": "allowed_values", "column": "first_name", "params": {"values": ["Mona"]}}]}
        version = self.im.insert_contract("acme", "customers", "approved", json.dumps(contract), "h", "{}", "[]")
        self.assertEqual(version, 1)

        dry = self.run_script("--dry-run")
        self.assertIn("WOULD SCRUB | acme | customers", dry)
        self.assertIn("samples", json.dumps(self.stored_profile(profile_id)))   # a dry run changes nothing

        report = self.run_script("--report-contracts")
        self.assertIn("1 of 1 profile(s) had scrubbing", report)
        self.assertIn("REVIEW | acme | customers v1 | first_name: pii_name_hint", report)

        stored = self.stored_profile(profile_id)
        by = {c["name"]: c for c in stored["columns"]}
        self.assertEqual(by["status"]["top_values"], [{"value": "paid", "count": 5}])
        self.assertNotIn("top_values", by["first_name"])
        self.assertNotIn("Mona", json.dumps(stored))
        self.assertEqual(by["first_name"]["values_withheld"], "pii_name_hint")

        self.assertIn("0 of 1 profile(s) had scrubbing", self.run_script())   # idempotent


if __name__ == "__main__":
    unittest.main()
