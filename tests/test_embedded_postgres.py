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

    def test_full_flow_ingest_profile_classify_contract_catalog_audit(self):
        import build_catalog as bc
        import classify_bronze as cb
        import ingest_bronze as ib
        import resolve_contracts as rc
        from ingestion.generators import generate_data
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

                ib.main(run_id="pg_run_2", data_dir=Path(gen))  # unchanged files are skipped by checksum
                with im.get_connection() as c, c.cursor() as cur:
                    cur.execute("SELECT outcome, count(*) FROM ingestion_run_files WHERE run_id = 'pg_run_2' GROUP BY 1")
                    self.assertEqual(cur.fetchall(), [("SKIPPED", 15)])

                for tenant in im.list_tenants():
                    cb.main(tenant)
                    first = rc.resolve(tenant)
                    self.assertTrue(all("proposed" in m for m in first.values()), first)
                    for dataset in sorted(im.list_contracts_by_status(tenant, "proposed")):
                        rc.approve(tenant, dataset, "tester")
                    self.assertTrue(all(m.startswith("unchanged") for m in rc.resolve(tenant).values()))
                    bc.build_and_store(tenant)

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


if __name__ == "__main__":
    unittest.main()
