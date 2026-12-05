"""Tests for Bronze file discovery, integrity, and row-count reconciliation."""

from pathlib import Path
import sys
import unittest

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from fakes import BaseBronzeValidationTestCase  # noqa: E402
from quality.bronze.config import ValidationConfig  # noqa: E402
from quality.bronze.s3_storage import S3Storage  # noqa: E402
from quality.bronze.validation_engine import validate_ingestion  # noqa: E402


class TestBronzeDiscoveryAndIntegrity(BaseBronzeValidationTestCase):
    def test_multi_tenant_variable_datasets_multi_file_and_skipped(self):
        """Scenarios 1, 2, 3 (+ SKIPPED): multiple tenants, variable datasets, multi-file."""
        run_id = "run_multi_001"
        entries = [
            ("tenant_a", "orders", "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/part=0/part0.parquet", 12, "SUCCESS"),
            ("tenant_a", "orders", "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/part=1/part1.parquet", 8, "SUCCESS"),
            ("tenant_b", "customers", "bronze/tenant_id=tenant_b/dataset=customers/ingestion_date=2026-11-30/customers.parquet", 5, "SKIPPED"),
            ("tenant_b", "orders", "bronze/tenant_id=tenant_b/dataset=orders/ingestion_date=2026-12-01/orders.parquet", 7, "SUCCESS"),
            ("tenant_b", "invoices", "bronze/tenant_id=tenant_b/dataset=invoices/ingestion_date=2026-12-01/invoices.parquet", 4, "SUCCESS"),
            ("tenant_c", "events", "bronze/tenant_id=tenant_c/dataset=events/ingestion_date=2026-12-01/events.parquet", 9, "SUCCESS"),
        ]
        self.repo.add_run(run_id, expected_file_count=len(entries))
        for idx, (tenant, dataset, key, rows, outcome) in enumerate(entries):
            rc, sz, pq_hash = self.create_standard_parquet(tenant, dataset, key, rows)
            self.repo.add_expected_file(
                run_id, tenant, dataset, f"{dataset}_{idx}.csv", f"csvhash_{idx}",
                outcome=outcome, s3_key=key, row_count=rc,
                file_size_bytes=sz, parquet_checksum=pq_hash,
            )

        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "PASSED")
        self.assertEqual(report.expected_files, 6)
        self.assertEqual(report.actual_files, 6)
        self.assertEqual(report.validated_files, 6)
        self.assertEqual(report.total_rows, 45)
        self.assertEqual(report.rows_by_tenant, {"tenant_a": 20, "tenant_b": 16, "tenant_c": 9})
        self.assertEqual(report.rows_by_dataset["tenant_a"]["orders"], 20)

    def test_missing_files(self):
        """Scenario 4: missing S3 object fails validation."""
        run_id = "run_missing"
        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_x", "orders", "orders.csv", "h1",
            s3_key="bronze/tenant_id=tenant_x/dataset=orders/ingestion_date=2026-12-01/missing.parquet",
            row_count=10,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertEqual(len(report.missing_files), 1)
        self.assertIn("MISSING_S3_OBJECT", [c.check_name for c in report.file_results[0].failed_checks])

    def test_unexpected_files(self):
        """Scenario 5: untracked S3 object in touched partition fails validation."""
        run_id = "run_unexpected"
        key = "bronze/tenant_id=tenant_x/dataset=orders/ingestion_date=2026-12-01/expected.parquet"
        rogue_key = "bronze/tenant_id=tenant_x/dataset=orders/ingestion_date=2026-12-01/rogue.parquet"
        rc, sz, pq_hash = self.create_standard_parquet("tenant_x", "orders", key, 5)
        self.create_standard_parquet("tenant_x", "orders", rogue_key, 3)

        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_x", "orders", "orders.csv", "h1",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertEqual(report.unexpected_files, [rogue_key])
        self.assertIn("UNEXPECTED_S3_OBJECTS", [c.check_name for c in report.failed_checks])

    def test_empty_parquet_file(self):
        """Scenario 6: 0-row Parquet file fails validation when allow_empty=False."""
        run_id = "run_empty"
        key = "bronze/tenant_id=tenant_x/dataset=orders/ingestion_date=2026-12-01/empty.parquet"
        rc, sz, pq_hash = self.create_standard_parquet("tenant_x", "orders", key, 0)
        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_x", "orders", "orders.csv", "h1",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertIn("EMPTY_DATASET", [c.check_name for c in report.file_results[0].failed_checks])

    def test_corrupted_parquet_file(self):
        """Scenario 7: corrupted Parquet bytes fail PARQUET_READABILITY cleanly."""
        run_id = "run_corrupt"
        key = "bronze/tenant_id=tenant_x/dataset=orders/ingestion_date=2026-12-01/corrupt.parquet"
        obj = self.s3.put_bytes(key, b"NOT_A_VALID_PARQUET_FILE")
        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_x", "orders", "orders.csv", "h1",
            s3_key=key, row_count=5, file_size_bytes=obj.size,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertIn("PARQUET_READABILITY", [c.check_name for c in report.file_results[0].failed_checks])

    def test_row_count_mismatch(self):
        """Scenario 10: actual Parquet row count differs from manifest row_count."""
        run_id = "run_row_mismatch"
        key = "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/orders.parquet"
        _, sz, pq_hash = self.create_standard_parquet("tenant_a", "orders", key, 10)
        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_a", "orders", "orders.csv", "h1",
            s3_key=key, row_count=99, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertIn("ROW_COUNT_MISMATCH", [c.check_name for c in report.file_results[0].failed_checks])

    def test_collision_safe_downloads_and_paginated_s3_listing(self):
        """Verify identical basenames across tenants do not overwrite and S3 pagination works."""
        key1 = "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/data.parquet"
        key2 = "bronze/tenant_id=tenant_b/dataset=orders/ingestion_date=2026-12-01/data.parquet"
        f1 = self.staging_dir / "a.parquet"
        f2 = self.staging_dir / "b.parquet"
        f1.parent.mkdir(parents=True, exist_ok=True)
        f1.write_bytes(b"tenant_a_bytes")
        f2.write_bytes(b"tenant_b_bytes")
        self.s3.put_file(key1, f1)
        self.s3.put_file(key2, f2)

        temp_dl = self.tmp_dir / "dl"
        p1 = self.s3.download_to_temp(key1, temp_dl)
        p2 = self.s3.download_to_temp(key2, temp_dl)
        self.assertNotEqual(p1, p2)
        self.assertEqual(p1.read_bytes(), b"tenant_a_bytes")
        self.assertEqual(p2.read_bytes(), b"tenant_b_bytes")

        class _FakePaginator:
            def paginate(self, **kwargs):
                yield {"Contents": [{"Key": "bronze/a/1.parquet", "Size": 10, "ETag": '"e1"'}]}
                yield {"Contents": [{"Key": "bronze/a/2.parquet", "Size": 20, "ETag": '"e2"'}]}

        class _FakeBotoClient:
            def get_paginator(self, op_name):
                assert op_name == "list_objects_v2"
                return _FakePaginator()

        storage = S3Storage(config=ValidationConfig(s3_page_size=1), client=_FakeBotoClient())
        listed = storage.list_objects(["bronze/a/"])
        self.assertEqual(set(listed.keys()), {"bronze/a/1.parquet", "bronze/a/2.parquet"})


if __name__ == "__main__":
    unittest.main()
