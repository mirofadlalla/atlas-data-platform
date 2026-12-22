"""Tenant / logical dataset / artifact / snapshot identity, on a real PostgreSQL (bundled pgserver)."""

import os
from pathlib import Path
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

SUM_A, SUM_B, SUM_C = "a" * 64, "b" * 64, "c" * 64


@unittest.skipUnless(HAS_PGSERVER, "pgserver is not installed")
class TestIdentityModel(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import pgserver

        cls.pg = pgserver.get_server(tempfile.mkdtemp(prefix="pg_ident_"), cleanup_mode="delete")
        cls.host = cls.pg.get_uri().split("host=")[1]
        cls.counter = 0

    @classmethod
    def tearDownClass(cls):
        cls.pg.cleanup()

    def setUp(self):
        import psycopg

        type(self).counter += 1
        db = f"ident_{type(self).counter}"
        with psycopg.connect(host=self.host, dbname="postgres", user="postgres", autocommit=True) as c:
            c.execute(f"CREATE DATABASE {db}")
        patcher = mock.patch.dict(os.environ, {
            "POSTGRES_HOST": self.host, "POSTGRES_PORT": "5432", "POSTGRES_DB": db,
            "POSTGRES_USER": "postgres", "POSTGRES_PASSWORD": "",
        })
        patcher.start()
        self.addCleanup(patcher.stop)
        import identity_repository as repo
        import init_metadata

        self.repo, self.im = repo, init_metadata
        init_metadata.ensure_manifest_table()

    def query(self, sql, params=None):
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else None

    # --- tenants and logical datasets ---------------------------------------------------------
    def test_tenant_has_a_stable_uuid_and_distinct_external_ids_never_merge(self):
        first = self.repo.get_or_create_tenant("acme-corp")
        self.assertEqual(self.repo.get_or_create_tenant("acme-corp"), first)
        self.assertNotEqual(self.repo.get_or_create_tenant("acme_corp"), first)   # the old safe_name collision
        self.assertNotEqual(self.repo.get_or_create_tenant("Acme-Corp"), first)

    def test_blank_tenant_or_dataset_is_rejected_by_the_database(self):
        import psycopg

        with self.assertRaises(psycopg.errors.CheckViolation):
            self.repo.get_or_create_tenant("   ")
        with self.assertRaises(psycopg.errors.CheckViolation):
            self.repo.register_upload_artifact("acme", " ", "f.csv", SUM_A)

    # --- artifacts: content is identity, the file name is a label -------------------------------
    def test_same_content_is_one_artifact_whatever_the_file_is_called(self):
        a = self.repo.register_upload_artifact("acme", "orders", "orders.csv", SUM_A, 10)
        again = self.repo.register_upload_artifact("acme", "orders", "ORDERS (copy).csv", SUM_A, 10)
        self.assertTrue(a.created)
        self.assertFalse(again.created)
        self.assertEqual(again.id, a.id)
        self.assertEqual(self.query("SELECT display_filename FROM upload_artifacts"), [("orders.csv",)])

    def test_new_content_under_the_same_name_is_a_new_artifact_of_the_same_dataset(self):
        a = self.repo.register_upload_artifact("acme", "orders", "orders.csv", SUM_A)
        b = self.repo.register_upload_artifact("acme", "orders", "orders.csv", SUM_B)
        self.assertNotEqual(a.id, b.id)
        self.assertEqual(a.logical_dataset_id, b.logical_dataset_id)

    def test_same_content_in_two_tenants_is_two_artifacts(self):
        a = self.repo.register_upload_artifact("acme", "orders", "o.csv", SUM_A)
        b = self.repo.register_upload_artifact("beta", "orders", "o.csv", SUM_A)
        self.assertNotEqual(a.id, b.id)
        self.assertNotEqual(a.tenant_uuid, b.tenant_uuid)

    def test_artifact_content_is_immutable_but_its_label_is_not(self):
        import psycopg

        a = self.repo.register_upload_artifact("acme", "orders", "o.csv", SUM_A, 10)
        self.query("UPDATE upload_artifacts SET display_filename = 'renamed.csv' WHERE id = %s", (a.id,))
        for column, value in (("content_checksum", SUM_B), ("size_bytes", 99)):
            with self.subTest(column=column), self.assertRaises(psycopg.errors.RaiseException):
                self.query(f"UPDATE upload_artifacts SET {column} = %s WHERE id = %s", (value, a.id))
        self.assertEqual(self.query("SELECT display_filename, size_bytes FROM upload_artifacts"), [("renamed.csv", 10)])

    # --- snapshots ---------------------------------------------------------------------------
    def test_snapshot_is_identified_by_content_not_by_order_or_run(self):
        a = self.repo.register_upload_artifact("acme", "orders", "o1.csv", SUM_A)
        b = self.repo.register_upload_artifact("acme", "orders", "o2.csv", SUM_B)
        first = self.repo.create_snapshot("acme", "orders", [a.id, b.id])
        again = self.repo.create_snapshot("acme", "orders", [b.id, a.id])
        self.assertTrue(first.created)
        self.assertFalse(again.created)
        self.assertEqual(again.id, first.id)
        only_a = self.repo.create_snapshot("acme", "orders", [a.id])
        self.assertNotEqual(only_a.id, first.id)
        self.assertEqual(first.fingerprint, self.repo.fingerprint_checksums([SUM_B, SUM_A]))

    def test_snapshots_and_their_members_are_immutable(self):
        import psycopg

        a = self.repo.register_upload_artifact("acme", "orders", "o.csv", SUM_A)
        snap = self.repo.create_snapshot("acme", "orders", [a.id])
        for sql in (
            "UPDATE dataset_snapshots SET content_fingerprint = 'x' WHERE id = %s",
            "DELETE FROM dataset_snapshots WHERE id = %s",
            "UPDATE snapshot_artifacts SET artifact_id = artifact_id WHERE snapshot_id = %s",
            "DELETE FROM snapshot_artifacts WHERE snapshot_id = %s",
        ):
            with self.subTest(sql=sql), self.assertRaises(psycopg.errors.RaiseException):
                self.query(sql, (snap.id,))

    def test_an_artifact_of_another_tenant_cannot_join_a_snapshot(self):
        import psycopg

        mine = self.repo.register_upload_artifact("acme", "orders", "o.csv", SUM_A)
        theirs = self.repo.register_upload_artifact("beta", "orders", "o.csv", SUM_B)
        with self.assertRaises(ValueError):
            self.repo.create_snapshot("acme", "orders", [mine.id, theirs.id])
        # and the database refuses it even when the repository is bypassed
        snap = self.repo.create_snapshot("acme", "orders", [mine.id])
        with self.assertRaises(psycopg.errors.ForeignKeyViolation):
            self.query(
                "INSERT INTO snapshot_artifacts (snapshot_id, artifact_id, tenant_uuid, logical_dataset_id) "
                "VALUES (%s, %s, %s, %s)", (snap.id, theirs.id, snap.tenant_uuid, snap.logical_dataset_id))

    def test_an_artifact_of_another_dataset_cannot_join_a_snapshot(self):
        orders = self.repo.register_upload_artifact("acme", "orders", "o.csv", SUM_A)
        returns = self.repo.register_upload_artifact("acme", "returns", "r.csv", SUM_B)
        with self.assertRaises(ValueError):
            self.repo.create_snapshot("acme", "orders", [orders.id, returns.id])

    def test_empty_snapshot_is_rejected(self):
        with self.assertRaises(ValueError):
            self.repo.create_snapshot("acme", "orders", [])

    # --- migration backfill ------------------------------------------------------------------
    def test_databases_that_predate_artifacts_are_backfilled_and_linked(self):
        import migrate_metadata
        from alembic import command

        command.downgrade(migrate_metadata.alembic_config(), "0001")
        with self.im.get_connection() as c:
            for tenant, dataset, checksum, name, status in (
                ("acme", "orders", SUM_A, "orders.csv", "SUCCESS"),
                ("acme", "returns", SUM_B, "returns.csv", "FAILED"),
                ("beta", "orders", SUM_C, "o.csv", "SUCCESS"),
            ):
                c.execute(
                    "INSERT INTO ingestion_manifest (tenant_id, dataset, source_file, checksum, status) "
                    "VALUES (%s, %s, %s, %s, %s)", (tenant, dataset, name, checksum, status))
        migrate_metadata.upgrade("head")

        self.assertEqual(self.query("SELECT external_id FROM tenants ORDER BY 1"), [("acme",), ("beta",)])
        self.assertEqual(self.query("SELECT count(*) FROM upload_artifacts"), [(3,)])
        self.assertEqual(
            self.query("SELECT count(*) FROM ingestion_manifest WHERE artifact_id IS NULL"), [(0,)])
        linked = self.query(
            "SELECT m.tenant_id, m.dataset, a.display_filename, a.content_checksum = m.checksum "
            "FROM ingestion_manifest m JOIN upload_artifacts a ON a.id = m.artifact_id ORDER BY 1, 2")
        self.assertEqual(linked, [("acme", "orders", "orders.csv", True), ("acme", "returns", "returns.csv", True),
                                  ("beta", "orders", "o.csv", True)])


if __name__ == "__main__":
    unittest.main()
