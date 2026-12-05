"""Tests for Silver idempotency, retry safety, partial failures, and Bronze gate enforcement."""

from datetime import date, datetime, timezone
from pathlib import Path
import sys
import unittest

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from silver_fakes import BaseSilverTestCase  # noqa: E402
from transform.silver.pipeline import SilverPipeline, SilverPipelineError  # noqa: E402


class TestSilverIdempotencyAndReliability(BaseSilverTestCase):
    def test_bronze_gate_enforced_fail_closed(self):
        run_id = "run_unvalidated"
        pipeline = SilverPipeline(
            config=self.config,
            manifest_repo=self.manifest_repo,
            silver_repo=self.silver_repo,
            s3_storage=self.s3,
            spark=self.spark,
        )
        with self.assertRaises(RuntimeError):
            pipeline.run(run_id)

        self.manifest_repo.validation_runs[(run_id, 1)] = {
            "validation_run_id": "v1",
            "run_id": run_id,
            "attempt_number": 1,
            "status": "FAILED",
            "expected_files": 1,
            "actual_files": 0,
            "missing_files_count": 1,
            "unexpected_files_count": 0,
            "failed_checks_count": 1,
            "total_rows": 0,
        }
        with self.assertRaises(RuntimeError):
            pipeline.run(run_id)

    def test_idempotent_rerun_skips_unchanged_and_force_replaces_without_duplicates(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        run1 = "run_idem_1"
        self.mark_bronze_passed(run1)
        cust_df = self.spark.createDataFrame(
            [("C0001", "Ali", "Hassan", "ali@example.com", "Egypt", date(2026, 1, 1), "t1", "customers", "c.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        self.publish_bronze_df(run1, "t1", "customers", cust_df, checksum="chk_cust_1")

        pipeline = SilverPipeline(
            config=self.config,
            manifest_repo=self.manifest_repo,
            silver_repo=self.silver_repo,
            s3_storage=self.s3,
            spark=self.spark,
        )
        r1 = pipeline.run(run1)
        self.assertEqual(r1.dataset_summaries[0].status, "SUCCESS")
        self.assertEqual(r1.total_cleaned_rows, 1)

        # Second run with identical checksums/schema/version skips cleanly
        run2 = "run_idem_2"
        self.mark_bronze_passed(run2)
        self.publish_bronze_df(run2, "t1", "customers", cust_df, checksum="chk_cust_1")
        r2 = pipeline.run(run2)
        self.assertEqual(r2.dataset_summaries[0].status, "SKIPPED")
        self.assertEqual(r2.total_cleaned_rows, 1)

        # Forced retry overwrites cleanly without duplicating S3 rows
        r3 = pipeline.run(run2, attempt_number=2, force=True)
        self.assertEqual(r3.dataset_summaries[0].status, "SUCCESS")
        val = pipeline.validate_silver_run(run2)
        self.assertEqual(val["status"], "PASSED")
        self.assertEqual(val["total_cleaned_rows"], 1)

    def test_partial_failure_records_partial_status_and_blocks_validation(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        run_id = "run_partial"
        self.mark_bronze_passed(run_id)
        good_df = self.spark.createDataFrame(
            [("C0001", "Ali", "Hassan", "ali@example.com", "Egypt", date(2026, 1, 1), "tenant_good", "customers", "c.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        bad_df = self.spark.createDataFrame(
            [("C0001", "Ali", "Hassan", "ali@example.com", "Egypt", date(2026, 1, 1), "wrong_tenant", "customers", "c.csv", ts)],
            ["customer_id", "first_name", "last_name", "email", "country", "created_at", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        self.publish_bronze_df(run_id, "tenant_good", "customers", good_df)
        self.publish_bronze_df(run_id, "tenant_bad", "customers", bad_df)

        pipeline = SilverPipeline(
            config=self.config,
            manifest_repo=self.manifest_repo,
            silver_repo=self.silver_repo,
            s3_storage=self.s3,
            spark=self.spark,
        )
        with self.assertRaises(SilverPipelineError):
            pipeline.run(run_id)

        run_meta = self.silver_repo.get_latest_silver_run(run_id)
        self.assertEqual(run_meta["status"], "PARTIAL_FAILURE")
        with self.assertRaises(SilverPipelineError):
            pipeline.validate_silver_run(run_id)


if __name__ == "__main__":
    unittest.main()
