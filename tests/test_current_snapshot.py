"""A dataset is at a snapshot, and every reader starts from it. Real PostgreSQL (pgserver); real ingestion."""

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

A, B, C = "a" * 64, "b" * 64, "c" * 64


def csv_with(rows: int) -> bytes:
    return ("order_id,amount\r\n" + "".join(f"O{i},{i}.50\r\n" for i in range(rows))).encode()


@unittest.skipUnless(HAS_PGSERVER, "pgserver is not installed")
class SnapshotCase(unittest.TestCase):
    counter = iter(range(1, 10_000))

    @classmethod
    def setUpClass(cls):
        import pgserver

        cls.pg = pgserver.get_server(tempfile.mkdtemp(prefix="pg_snap_"), cleanup_mode="delete")
        cls.host = cls.pg.get_uri().split("host=")[1]

    @classmethod
    def tearDownClass(cls):
        cls.pg.cleanup()

    def setUp(self):
        import psycopg

        db = f"snap_{next(self.counter)}"
        with psycopg.connect(host=self.host, dbname="postgres", user="postgres", autocommit=True) as c:
            c.execute(f"CREATE DATABASE {db}")
        patcher = mock.patch.dict(os.environ, {
            "POSTGRES_HOST": self.host, "POSTGRES_PORT": "5432", "POSTGRES_DB": db,
            "POSTGRES_USER": "postgres", "POSTGRES_PASSWORD": ""})
        patcher.start()
        self.addCleanup(patcher.stop)
        import identity_repository
        import init_metadata
        import snapshot_reader

        self.repo, self.im, self.reader = identity_repository, init_metadata, snapshot_reader
        init_metadata.ensure_manifest_table()

    def sql(self, query, params=None):
        with self.im.get_connection() as c, c.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall() if cur.description else None

    def artifact(self, tenant, dataset, checksum):
        return self.repo.register_upload_artifact(tenant, dataset, f"{dataset}.csv", checksum, 10)

    def snapshot(self, tenant, dataset, checksum):
        return self.repo.create_snapshot(tenant, dataset, [self.artifact(tenant, dataset, checksum).id])


class TestCurrentPointer(SnapshotCase):
    def test_a_new_dataset_has_no_current_snapshot_until_one_is_activated(self):
        snap = self.snapshot("acme", "orders", A)
        self.assertEqual(self.reader.list_current_datasets("acme"), [])
        self.repo.activate_snapshot(snap.id)
        (current,) = self.reader.list_current_datasets("acme")
        self.assertEqual((current.dataset, current.snapshot_id, current.fingerprint), ("orders", snap.id, snap.fingerprint))
        self.assertEqual(self.reader.get_current_dataset("acme", "orders").snapshot_id, snap.id)
        self.assertIsNone(self.reader.get_current_dataset("acme", "nope"))
        self.assertIsNone(self.reader.get_current_dataset("globex", "orders"))

    def test_going_back_to_earlier_content_moves_the_pointer_back_without_new_history(self):
        a = self.snapshot("acme", "orders", A)
        b = self.snapshot("acme", "orders", B)
        for snap, expected in ((a, a.id), (b, b.id), (a, a.id)):
            self.repo.activate_snapshot(snap.id)
            self.assertEqual(self.reader.get_current_dataset("acme", "orders").snapshot_id, expected)
        self.assertEqual(self.sql("SELECT count(*) FROM dataset_snapshots"), [(2,)])
        again = self.repo.create_snapshot("acme", "orders", [self.artifact("acme", "orders", A).id])
        self.assertEqual((again.id, again.created), (a.id, False))      # identical content is the same snapshot

    def test_datasets_of_different_tenants_have_independent_pointers(self):
        a = self.snapshot("acme", "orders", A)
        g = self.snapshot("globex", "orders", A)
        self.repo.activate_snapshot(a.id)
        self.assertEqual([c.dataset for c in self.reader.list_current_datasets("acme")], ["orders"])
        self.assertEqual(self.reader.list_current_datasets("globex"), [])
        self.repo.activate_snapshot(g.id)
        self.assertNotEqual(self.reader.get_current_dataset("acme", "orders").snapshot_id,
                            self.reader.get_current_dataset("globex", "orders").snapshot_id)

    def test_the_database_refuses_a_pointer_to_another_tenants_or_datasets_snapshot(self):
        import psycopg

        mine = self.snapshot("acme", "orders", A)
        theirs = self.snapshot("globex", "orders", B)
        other_dataset = self.snapshot("acme", "returns", C)
        for foreign in (theirs, other_dataset):
            with self.subTest(snapshot=foreign.id), self.assertRaises(psycopg.errors.ForeignKeyViolation):
                self.sql("UPDATE logical_datasets SET current_snapshot_id = %s WHERE id = %s",
                         (foreign.id, mine.logical_dataset_id))
        self.assertEqual(self.sql("SELECT current_snapshot_id FROM logical_datasets WHERE id = %s", (mine.logical_dataset_id,)),
                         [(None,)])


class TestMigration0004(SnapshotCase):
    RUN = "11111111-1111-1111-1111-111111111111"

    def legacy_database(self):
        """A database as it was before artifacts and snapshots existed: ingested files, a Silver output, a serving load."""
        import migrate_metadata
        from alembic import command

        command.downgrade(migrate_metadata.alembic_config(), "0001")
        with self.im.get_connection() as c:
            for tenant, dataset, checksum, status, ingested in (
                ("acme", "orders", A, "SUCCESS", "2026-01-01"),
                ("acme", "orders", B, "SUCCESS", "2026-02-01"),     # the latest: what readers used to pick
                ("acme", "returns", C, "FAILED", "2026-03-01"),     # never succeeded: no snapshot
                ("globex", "orders", A, "SUCCESS", "2026-01-15"),
            ):
                c.execute("INSERT INTO ingestion_manifest (tenant_id, dataset, source_file, checksum, status, ingested_at) "
                          "VALUES (%s, %s, 'f.csv', %s, %s, %s)", (tenant, dataset, checksum, status, ingested))
            c.execute("INSERT INTO ingestion_runs (run_id, status) VALUES ('r1', 'SUCCESS')")
            c.execute("INSERT INTO silver_processing_runs (silver_run_id, ingestion_run_id, transformation_version, status) "
                      "VALUES (%s, 'r1', 't1', 'SUCCESS')", (self.RUN,))
            for tenant, checksums in (("acme", [B]), ("globex", [A]), ("acme-old", ["f" * 64])):
                c.execute("INSERT INTO silver_dataset_outputs (silver_run_id, tenant_id, dataset, canonical_version, "
                          "transformation_version, status, input_checksums) VALUES (%s, %s, 'orders', 'c1', 't1', 'SUCCESS', %s::jsonb)",
                          (self.RUN, tenant, __import__("json").dumps(checksums)))
            c.execute("INSERT INTO serving_loads (tenant_id, dataset, silver_source, contract_hash, loader_version, row_count) "
                      "VALUES ('acme', 'orders', 'src', 'h', 1, 5)")

    def test_every_datasets_latest_successful_file_becomes_its_current_snapshot(self):
        import migrate_metadata
        from ingestion.identity import fingerprint_checksums

        self.legacy_database()
        migrate_metadata.upgrade("head")

        current = {(c.tenant_id, c.dataset): c for t in ("acme", "globex") for c in self.reader.list_current_datasets(t)}
        self.assertEqual(sorted(current), [("acme", "orders"), ("globex", "orders")])    # the FAILED-only dataset has none
        self.assertEqual(current[("acme", "orders")].fingerprint, fingerprint_checksums([B]))   # the latest, not the first
        self.assertEqual(current[("globex", "orders")].fingerprint, fingerprint_checksums([A]))
        manifests = {m["dataset"]: m for m in self.reader.current_manifests("acme")}
        self.assertEqual(manifests["orders"]["checksum"], B)

    def test_existing_silver_outputs_are_linked_to_the_snapshot_they_were_built_from(self):
        import migrate_metadata

        self.legacy_database()
        migrate_metadata.upgrade("head")
        linked = dict(self.sql("SELECT tenant_id, snapshot_id::text FROM silver_dataset_outputs"))
        self.assertEqual(linked["acme"], self.reader.get_current_dataset("acme", "orders").snapshot_id)
        self.assertEqual(linked["globex"], self.reader.get_current_dataset("globex", "orders").snapshot_id)
        self.assertIsNone(linked["acme-old"], "an output that matches no snapshot stays unlinked")
        self.assertEqual(self.sql("SELECT snapshot_id FROM serving_loads"), [(None,)])    # what ClickHouse holds is unknown

    def test_upgrading_twice_changes_nothing(self):
        import migrate_metadata

        self.legacy_database()
        migrate_metadata.upgrade("head")
        first = self.sql("SELECT d.name, d.current_snapshot_id::text FROM logical_datasets d ORDER BY 1, 2")
        migrate_metadata.upgrade("head")
        self.assertEqual(self.sql("SELECT d.name, d.current_snapshot_id::text FROM logical_datasets d ORDER BY 1, 2"), first)

    def test_downgrade_restores_the_previous_schema_exactly(self):
        import migrate_metadata
        from alembic import command
        from schema_snapshot import snapshot

        cfg = migrate_metadata.alembic_config()
        command.downgrade(cfg, "0003")                       # setUp left the database at head
        with self.im.get_connection() as c:
            before = snapshot(c)
        migrate_metadata.upgrade("head")
        with self.im.get_connection() as c:
            self.assertNotEqual(snapshot(c), before)
        command.downgrade(cfg, "0003")
        with self.im.get_connection() as c:
            self.assertEqual(snapshot(c), before)


class TestFollowsIngestion(SnapshotCase):
    """The pointer moves with real runs of ingest_bronze, and the readers follow it."""

    def setUp(self):
        super().setUp()
        from test_embedded_postgres import FileS3

        self.s3 = FileS3()
        self.landing = Path(tempfile.mkdtemp(prefix="landing_"))
        self.folder = self.landing / "tenant_id=acme"
        self.folder.mkdir()

    def ingest(self, run_id):
        import ingest_bronze as ib

        with mock.patch.object(ib, "get_s3_client", lambda: self.s3), \
                mock.patch.object(ib, "ensure_bucket_exists", lambda *a, **k: None), \
                mock.patch.object(ib, "TEMP_DIR", Path(tempfile.mkdtemp())):
            try:
                ib.main(run_id=run_id, data_dir=self.landing)
            except SystemExit as exc:
                return exc.code
        return 0

    def put(self, rows):
        (self.folder / "orders.csv").write_bytes(csv_with(rows))

    def at(self):
        """(rows in the profile of the current snapshot, checksum of its Bronze file)."""
        current = self.reader.get_current_dataset("acme", "orders")
        profile = self.reader.profile_for_snapshot(current.snapshot_id)
        manifest = self.reader.current_manifests("acme")[0]
        self.assertEqual(manifest["snapshot_id"], current.snapshot_id)
        return profile["row_count"], manifest["checksum"], current.snapshot_id

    def test_every_reader_follows_the_dataset_through_a_change_and_back(self):
        self.put(10)
        self.assertEqual(self.ingest("r1"), 0)
        rows_a, checksum_a, snap_a = self.at()
        self.assertEqual(rows_a, 10)

        self.put(20)
        self.assertEqual(self.ingest("r2"), 0)
        rows_b, checksum_b, snap_b = self.at()
        self.assertEqual(rows_b, 20)
        self.assertNotEqual((checksum_b, snap_b), (checksum_a, snap_a))

        self.put(10)                                    # the old file comes back
        self.assertEqual(self.ingest("r3"), 0)
        self.assertEqual(self.at(), (rows_a, checksum_a, snap_a), "the dataset is back at A, for every reader")
        self.assertEqual(self.sql("SELECT count(*) FROM dataset_snapshots"), [(2,)], "no third snapshot was invented")
        self.assertEqual(self.sql("SELECT count(*) FROM upload_artifacts"), [(2,)])

    def test_a_refused_file_leaves_the_dataset_where_it_was(self):
        self.put(10)
        self.assertEqual(self.ingest("r1"), 0)
        before = self.at()
        (self.folder / "orders.csv").write_bytes(b"order_id,amount\r\nO1,1\r\nO2,2,3,4\r\n")   # does not parse
        self.assertEqual(self.ingest("r2"), 1)
        self.assertEqual(self.at(), before)
        self.assertEqual(self.sql("SELECT count(*) FROM dataset_snapshots"), [(1,)])

    def test_two_datasets_move_independently(self):
        self.put(10)
        (self.folder / "returns.csv").write_bytes(csv_with(5))
        self.assertEqual(self.ingest("r1"), 0)
        returns_before = self.reader.get_current_dataset("acme", "returns").snapshot_id
        self.put(20)
        self.assertEqual(self.ingest("r2"), 0)
        self.assertEqual(self.reader.get_current_dataset("acme", "returns").snapshot_id, returns_before)
        self.assertEqual([c.dataset for c in self.reader.list_current_datasets("acme")], ["orders", "returns"])


class FakeSilver:
    def __init__(self, output):
        self.output = output

    def get_previous_successful_output(self, tenant_id, dataset):
        return self.output


class TestServingOutput(SnapshotCase):
    def setUp(self):
        super().setUp()
        self.a, self.b = self.snapshot("acme", "orders", A), self.snapshot("acme", "orders", B)

    def test_the_output_built_from_the_current_snapshot_is_fresh(self):
        self.repo.activate_snapshot(self.a.id)
        out = self.reader.serving_output(FakeSilver({"snapshot_id": self.a.id, "silver_run_id": "r"}), "acme", "orders")
        self.assertFalse(out["stale"])
        self.assertEqual(out["current_snapshot_id"], self.a.id)

    def test_an_output_from_an_earlier_snapshot_is_served_but_flagged_stale(self):
        self.repo.activate_snapshot(self.b.id)         # the dataset moved on; Silver has not caught up
        out = self.reader.serving_output(FakeSilver({"snapshot_id": self.a.id}), "acme", "orders")
        self.assertTrue(out["stale"])
        self.assertEqual((out["snapshot_id"], out["current_snapshot_id"]), (self.a.id, self.b.id))

    def test_an_output_linked_to_no_snapshot_is_flagged_too(self):
        self.repo.activate_snapshot(self.a.id)
        self.assertTrue(self.reader.serving_output(FakeSilver({"snapshot_id": None}), "acme", "orders")["stale"])

    def test_nothing_published_means_nothing_to_serve(self):
        self.repo.activate_snapshot(self.a.id)
        self.assertIsNone(self.reader.serving_output(FakeSilver(None), "acme", "orders"))

    def test_the_caller_gets_a_copy_not_the_repositorys_dict(self):
        self.repo.activate_snapshot(self.a.id)
        original = {"snapshot_id": self.a.id}
        self.reader.serving_output(FakeSilver(original), "acme", "orders")
        self.assertEqual(original, {"snapshot_id": self.a.id})


class TestEvaluationOutput(SnapshotCase):
    def load(self, snapshot_id):
        self.im.record_serving_load("acme", "orders", "src", "h", 1, 5, snapshot_id=snapshot_id)

    def test_it_compares_clickhouse_with_the_silver_data_that_was_loaded(self):
        snap = self.snapshot("acme", "orders", A)
        self.load(snap.id)
        out, problem = self.reader.evaluation_output(FakeSilver({"snapshot_id": snap.id}), "acme", "orders")
        self.assertEqual((out["snapshot_id"], problem), (snap.id, None))

    def test_it_refuses_when_clickhouse_is_behind_silver(self):
        old, new = self.snapshot("acme", "orders", A), self.snapshot("acme", "orders", B)
        self.load(old.id)
        out, problem = self.reader.evaluation_output(FakeSilver({"snapshot_id": new.id}), "acme", "orders")
        self.assertIsNone(out)
        self.assertIn("reload", problem)

    def test_nothing_published_is_not_a_problem_just_nothing_to_compare(self):
        self.assertEqual(self.reader.evaluation_output(FakeSilver(None), "acme", "orders"), (None, None))

    def test_before_the_first_load_there_is_no_mismatch_to_report(self):
        snap = self.snapshot("acme", "orders", A)
        out, problem = self.reader.evaluation_output(FakeSilver({"snapshot_id": snap.id}), "acme", "orders")
        self.assertEqual((out is not None, problem), (True, None))


if __name__ == "__main__":
    unittest.main()
