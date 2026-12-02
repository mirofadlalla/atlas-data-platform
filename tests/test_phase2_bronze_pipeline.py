from datetime import timedelta
import hashlib
from pathlib import Path
import sys
import tempfile
import unittest

from airflow.models import DagBag

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

from ingestion.generators import generate_data  # noqa: E402
import init_metadata  # noqa: E402
import ingest_bronze  # noqa: E402
import verify_bronze  # noqa: E402
import verify_manifest  # noqa: E402


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class TestPhase2AirflowDag(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dag_bag = DagBag(
            dag_folder=str(PROJECT_ROOT / "orchestration" / "dags"),
            include_examples=False,
        )

    def test_no_dag_import_errors(self):
        self.assertEqual(self.dag_bag.import_errors, {})

    def test_bronze_pipeline_structure_and_policies(self):
        dag = self.dag_bag.get_dag("atlas_bronze_pipeline")
        self.assertIsNotNone(dag)
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.dagrun_timeout, timedelta(minutes=45))

        expected_tasks = [
            "generate_synthetic_data",
            "ingest_bronze",
            "verify_bronze",
            "verify_manifest",
        ]
        self.assertEqual(set(dag.task_ids), set(expected_tasks))

        for task_id in expected_tasks:
            task = dag.get_task(task_id)
            self.assertEqual(task.retries, 2)
            self.assertEqual(task.retry_delay, timedelta(seconds=30))
            self.assertIsNotNone(task.execution_timeout)
            self.assertIsNotNone(task.on_failure_callback)

        self.assertEqual(
            dag.get_task("generate_synthetic_data").downstream_task_ids,
            {"ingest_bronze"},
        )
        self.assertEqual(
            dag.get_task("ingest_bronze").downstream_task_ids,
            {"verify_bronze"},
        )
        self.assertEqual(
            dag.get_task("verify_bronze").downstream_task_ids,
            {"verify_manifest"},
        )
        self.assertEqual(
            dag.get_task("verify_manifest").downstream_task_ids,
            set(),
        )


class TestPhase2DeterminismAndManifest(unittest.TestCase):
    def test_generate_data_is_deterministic_across_runs(self):
        orig_base_dir = generate_data.BASE_DIR
        try:
            with tempfile.TemporaryDirectory() as tmp1, tempfile.TemporaryDirectory() as tmp2:
                generate_data.BASE_DIR = Path(tmp1)
                generate_data.main()
                hashes_1 = {
                    p.relative_to(tmp1).as_posix(): _sha256(p)
                    for p in sorted(Path(tmp1).rglob("*.csv"))
                }

                generate_data.BASE_DIR = Path(tmp2)
                generate_data.main()
                hashes_2 = {
                    p.relative_to(tmp2).as_posix(): _sha256(p)
                    for p in sorted(Path(tmp2).rglob("*.csv"))
                }

            self.assertEqual(len(hashes_1), 15)
            self.assertEqual(hashes_1, hashes_2)
        finally:
            generate_data.BASE_DIR = orig_base_dir

    def test_failed_ingestion_records_error_in_manifest(self):
        init_metadata.ensure_manifest_table()
        test_tenant = "_test_tenant_failure"
        test_dataset = "broken_dataset"
        test_checksum = "0" * 64

        with tempfile.TemporaryDirectory() as tmp_dir:
            bad_csv = Path(tmp_dir) / f"{test_dataset}.csv"
            # Malformed UTF-8 bytes to force DuckDB CSV reader failure
            bad_csv.write_bytes(b"\xff\xfe\x00\x00invalid_csv_content\n\xff")
            actual_checksum = ingest_bronze.sha256_file(bad_csv)

            try:
                with self.assertRaises(Exception):
                    ingest_bronze.ingest_file(bad_csv, test_tenant)

                status = init_metadata.get_manifest_status(
                    test_tenant,
                    test_dataset,
                    actual_checksum,
                )
                self.assertEqual(status, "FAILED")

                with init_metadata.get_connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            SELECT status, error_message
                            FROM ingestion_manifest
                            WHERE tenant_id = %s
                              AND dataset = %s
                              AND checksum = %s
                            """,
                            (test_tenant, test_dataset, actual_checksum),
                        )
                        row = cur.fetchone()
                self.assertIsNotNone(row)
                self.assertEqual(row[0], "FAILED")
                self.assertTrue(bool(row[1]))
            finally:
                with init_metadata.get_connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            DELETE FROM ingestion_manifest
                            WHERE tenant_id = %s
                              AND dataset = %s
                              AND checksum IN (%s, %s)
                            """,
                            (test_tenant, test_dataset, test_checksum, actual_checksum),
                        )


class TestPhase2LiveIntegration(unittest.TestCase):
    def test_live_bronze_and_manifest_validation(self):
        verify_bronze.main()
        verify_manifest.main()


if __name__ == "__main__":
    unittest.main()
