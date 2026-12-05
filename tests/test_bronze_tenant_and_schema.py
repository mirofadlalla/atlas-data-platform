"""Tests for tenant isolation, schema evolution, quality policies, and retries."""

from pathlib import Path
import sys
import unittest

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from fakes import BaseBronzeValidationTestCase, write_parquet_from_sql  # noqa: E402
from quality.bronze.config import DatasetQualityPolicy, ValidationConfig  # noqa: E402
from quality.bronze.validation_engine import validate_ingestion  # noqa: E402
from quality.bronze.validation_report import ValidationReport  # noqa: E402


class TestBronzeTenantSchemaAndPolicies(BaseBronzeValidationTestCase):
    def test_tenant_mismatch(self):
        """Scenario 8: file containing wrong tenant_id compared to trusted manifest."""
        run_id = "run_tenant_mismatch"
        key = "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/orders.parquet"
        rc, sz, pq_hash = self.create_standard_parquet(
            "tenant_a", "orders", key, 5, override_tenant_sql="'tenant_b'"
        )
        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_a", "orders", "orders.csv", "h1",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertIn("TENANT_MISMATCH", [c.check_name for c in report.file_results[0].failed_checks])

    def test_cross_tenant_contamination(self):
        """Scenario 9: single Parquet file containing rows from multiple tenants."""
        run_id = "run_cross_tenant"
        key = "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/mixed.parquet"
        rc, sz, pq_hash = self.create_standard_parquet(
            "tenant_a",
            "orders",
            key,
            6,
            override_tenant_sql="CASE WHEN i % 2 = 0 THEN 'tenant_a' ELSE 'tenant_b' END",
        )
        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_a", "orders", "orders.csv", "h1",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertIn(
            "CROSS_TENANT_CONTAMINATION",
            [c.check_name for c in report.file_results[0].failed_checks],
        )

    def test_additive_schema_evolution(self):
        """Scenario 11: additive columns pass and increment registered schema version."""
        key1 = "bronze/tenant_id=tenant_z/dataset=orders/ingestion_date=2026-12-01/v1.parquet"
        rc1, sz1, h1 = self.create_standard_parquet("tenant_z", "orders", key1, 5)
        self.repo.add_run("run_v1", expected_file_count=1)
        self.repo.add_expected_file(
            "run_v1", "tenant_z", "orders", "orders.csv", "csv1",
            s3_key=key1, row_count=rc1, file_size_bytes=sz1, parquet_checksum=h1,
        )
        r1 = validate_ingestion("run_v1", config=self.config, manifest_repo=self.repo, s3_storage=self.s3)
        self.assertEqual(r1.status, "PASSED")
        self.assertEqual(self.repo.schemas[("tenant_z", "orders")].schema_version, 1)

        key2 = "bronze/tenant_id=tenant_z/dataset=orders/ingestion_date=2026-12-02/v2.parquet"
        rc2, sz2, h2 = self.create_standard_parquet(
            "tenant_z", "orders", key2, 7, extra_cols_sql="'USD' AS currency, 'web' AS channel"
        )
        self.repo.add_run("run_v2", expected_file_count=1)
        self.repo.add_expected_file(
            "run_v2", "tenant_z", "orders", "orders_v2.csv", "csv2",
            s3_key=key2, row_count=rc2, file_size_bytes=sz2, parquet_checksum=h2,
        )
        r2 = validate_ingestion("run_v2", config=self.config, manifest_repo=self.repo, s3_storage=self.s3)
        self.assertEqual(r2.status, "PASSED")
        self.assertEqual(r2.file_results[0].schema_result.status, "ADDITIVE_EVOLUTION")
        self.assertEqual(r2.file_results[0].schema_result.added_columns, ["currency", "channel"])
        self.assertEqual(self.repo.schemas[("tenant_z", "orders")].schema_version, 2)

    def test_incompatible_schema_changes(self):
        """Scenario 12: incompatible type changes and removed required columns fail."""
        self.repo.register_schema_version(
            tenant_id="tenant_z",
            dataset="orders",
            columns=[
                {"name": "record_id", "type": "BIGINT"},
                {"name": "payload", "type": "VARCHAR"},
                {"name": "must_have", "type": "VARCHAR"},
                {"name": "tenant_id", "type": "VARCHAR"},
                {"name": "dataset", "type": "VARCHAR"},
                {"name": "source_file", "type": "VARCHAR"},
                {"name": "ingested_at", "type": "TIMESTAMP WITH TIME ZONE"},
            ],
            required_columns=["must_have"],
        )
        key = "bronze/tenant_id=tenant_z/dataset=orders/ingestion_date=2026-12-02/bad_schema.parquet"
        local_pq = self.staging_dir / "bad_schema.parquet"
        sql = """
            SELECT
                CAST(i AS VARCHAR) AS record_id,
                'ok' AS payload,
                'tenant_z' AS tenant_id,
                'orders' AS dataset,
                'orders.csv' AS source_file,
                TIMESTAMPTZ '2026-12-02 00:00:00+00' AS ingested_at
            FROM range(4) AS t(i)
        """
        rc, sz, pq_hash = write_parquet_from_sql(local_pq, sql)
        self.s3.put_file(key, local_pq)

        self.repo.add_run("run_bad_schema", expected_file_count=1)
        self.repo.add_expected_file(
            "run_bad_schema", "tenant_z", "orders", "orders.csv", "csv_bad",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            "run_bad_schema", config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        check_names = {c.check_name for c in report.file_results[0].failed_checks}
        self.assertIn("MISSING_REQUIRED_COLUMNS", check_names)
        self.assertIn("INCOMPATIBLE_COLUMN_REMOVAL", check_names)
        self.assertIn("INCOMPATIBLE_TYPE_CHANGE", check_names)

    def test_duplicate_manifest_registrations(self):
        """Scenario 13: duplicate s3_key registrations fail validation."""
        run_id = "run_dup"
        key = "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/orders.parquet"
        rc, sz, pq_hash = self.create_standard_parquet("tenant_a", "orders", key, 5)
        self.repo.add_run(run_id, expected_file_count=2)
        self.repo.add_expected_file(
            run_id, "tenant_a", "orders", "orders_1.csv", "csv1",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        self.repo.add_expected_file(
            run_id, "tenant_a", "orders", "orders_2.csv", "csv2",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertTrue(len(report.duplicate_registrations) >= 1)
        self.assertIn("DUPLICATE_MANIFEST_REGISTRATIONS", [c.check_name for c in report.failed_checks])

    def test_partial_ingestion_failures(self):
        """Scenario 14: partial ingestion failure blocks PASSED status while reporting diagnostics."""
        run_id = "run_partial"
        key_ok = "bronze/tenant_id=tenant_a/dataset=customers/ingestion_date=2026-12-01/customers.parquet"
        rc, sz, pq_hash = self.create_standard_parquet("tenant_a", "customers", key_ok, 6)

        self.repo.add_run(run_id, status="PARTIAL_FAILURE", expected_file_count=2)
        self.repo.add_expected_file(
            run_id, "tenant_a", "customers", "customers.csv", "csv_ok",
            outcome="SUCCESS", manifest_status="SUCCESS",
            s3_key=key_ok, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        self.repo.add_expected_file(
            run_id, "tenant_a", "orders", "orders.csv", "csv_fail",
            outcome="FAILED", manifest_status="FAILED",
            s3_key=None, error_message="CSV decode failure",
        )
        report = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        self.assertEqual(report.expected_files, 2)
        self.assertEqual(report.validated_files, 1)
        failed_by_dataset = {fr.dataset: fr for fr in report.file_results}
        self.assertEqual(failed_by_dataset["customers"].status, "PASSED")
        self.assertEqual(failed_by_dataset["orders"].status, "FAILED")
        self.assertEqual(failed_by_dataset["orders"].failed_checks[0].check_name, "INGESTION_FAILED")

    def test_idempotent_validation_retries(self):
        """Scenario 15: repeated validation & persistence retries are idempotent."""
        run_id = "run_retry_idempotent"
        key = "bronze/tenant_id=tenant_a/dataset=orders/ingestion_date=2026-12-01/orders.parquet"
        rc, sz, pq_hash = self.create_standard_parquet("tenant_a", "orders", key, 8)
        self.repo.add_run(run_id, expected_file_count=1)
        self.repo.add_expected_file(
            run_id, "tenant_a", "orders", "orders.csv", "csv1",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )

        r1 = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3,
            persist_report=True, attempt_number=1,
        )
        r2 = validate_ingestion(
            run_id, config=self.config, manifest_repo=self.repo, s3_storage=self.s3,
            persist_report=True, attempt_number=1,
        )
        self.assertEqual(r1.status, "PASSED")
        self.assertEqual(r2.status, "PASSED")
        self.assertEqual(len(self.repo.validation_runs), 1)
        latest = self.repo.get_latest_validation_status(run_id)
        self.assertEqual(latest["status"], "PASSED")
        self.assertEqual(latest["total_rows"], 8)

        round_tripped = ValidationReport.from_dict(r2.to_dict())
        self.assertEqual(round_tripped.run_id, run_id)
        self.assertEqual(round_tripped.total_rows, 8)

    def test_configurable_dataset_quality_policy(self):
        """Verify optional technical quality policies (required non-null & unique keys)."""
        policy_cfg = ValidationConfig(
            max_workers=1,
            dataset_policies={
                "customers": DatasetQualityPolicy(
                    required_non_null_columns=("email",),
                    unique_key_columns=("record_id",),
                )
            },
        )
        key = "bronze/tenant_id=tenant_a/dataset=customers/ingestion_date=2026-12-01/customers.parquet"
        local_pq = self.staging_dir / "policy_fail.parquet"
        sql = """
            SELECT
                1 AS record_id, '' AS email, 'tenant_a' AS tenant_id,
                'customers' AS dataset, 'customers.csv' AS source_file,
                TIMESTAMPTZ '2026-12-01 00:00:00+00' AS ingested_at
            UNION ALL
            SELECT
                1 AS record_id, 'a@example.com' AS email, 'tenant_a' AS tenant_id,
                'customers' AS dataset, 'customers.csv' AS source_file,
                TIMESTAMPTZ '2026-12-01 00:00:00+00' AS ingested_at
        """
        rc, sz, pq_hash = write_parquet_from_sql(local_pq, sql)
        self.s3.put_file(key, local_pq)

        self.repo.add_run("run_policy", expected_file_count=1)
        self.repo.add_expected_file(
            "run_policy", "tenant_a", "customers", "customers.csv", "csv_pol",
            s3_key=key, row_count=rc, file_size_bytes=sz, parquet_checksum=pq_hash,
        )
        report = validate_ingestion(
            "run_policy", config=policy_cfg, manifest_repo=self.repo, s3_storage=self.s3
        )
        self.assertEqual(report.status, "FAILED")
        check_names = {c.check_name for c in report.file_results[0].failed_checks}
        self.assertIn("REQUIRED_COLUMN_NULLS", check_names)
        self.assertIn("DUPLICATE_KEYS", check_names)


if __name__ == "__main__":
    unittest.main()
