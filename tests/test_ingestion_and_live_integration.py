"""Tests for deterministic synthetic generation, manifest errors, and live Postgres/MinIO."""

import hashlib
import os
from pathlib import Path
import sys
import tempfile
import unittest
import uuid

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(PROJECT_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

from examples.ecommerce import generate_data  # noqa: E402
import init_metadata  # noqa: E402
import ingest_bronze  # noqa: E402
import verify_bronze  # noqa: E402
import verify_manifest  # noqa: E402

HAS_LIVE_INFRA = bool(os.getenv("POSTGRES_PASSWORD") and os.getenv("MINIO_ROOT_USER"))


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class TestDeterminismAndManifest(unittest.TestCase):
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

    @unittest.skipUnless(HAS_LIVE_INFRA, "PostgreSQL/MinIO credentials not configured in environment")
    def test_failed_ingestion_records_error_in_manifest(self):
        init_metadata.ensure_manifest_table()
        test_tenant = "_test_tenant_failure"
        test_dataset = "broken_dataset"
        test_checksum = "0" * 64

        with tempfile.TemporaryDirectory() as tmp_dir:
            bad_csv = Path(tmp_dir) / f"{test_dataset}.csv"
            bad_csv.write_bytes(b"\xff\xfe\x00\x00invalid_csv_content\n\xff")
            actual_checksum = ingest_bronze.sha256_file(bad_csv)

            try:
                with self.assertRaises(Exception):
                    ingest_bronze.ingest_file(bad_csv, test_tenant)

                status = init_metadata.get_manifest_status(
                    test_tenant, test_dataset, actual_checksum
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


@unittest.skipUnless(HAS_LIVE_INFRA, "PostgreSQL/MinIO credentials not configured in environment")
class TestLiveBronzeIntegration(unittest.TestCase):
    def test_live_bronze_and_manifest_validation(self):
        live_run_id = f"test_live__{uuid.uuid4().hex[:8]}"
        demo_dir = tempfile.TemporaryDirectory()
        self.addCleanup(demo_dir.cleanup)
        original_base = generate_data.BASE_DIR
        generate_data.BASE_DIR = Path(demo_dir.name)
        try:
            generate_data.main()
        finally:
            generate_data.BASE_DIR = original_base
        try:
            ingest_bronze.main(run_id=live_run_id, data_dir=Path(demo_dir.name))
            report = verify_bronze.main(run_id=live_run_id, persist=True)
            self.assertEqual(report.status, "PASSED")
            verify_manifest.main(run_id=live_run_id)
        finally:
            with init_metadata.get_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "DELETE FROM ingestion_runs WHERE run_id = %s",
                        (live_run_id,),
                    )


if __name__ == "__main__":
    unittest.main()
