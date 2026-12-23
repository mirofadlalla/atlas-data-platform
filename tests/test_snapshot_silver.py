"""Silver builds from, and remembers, snapshots: going back to earlier content reuses its output."""

from datetime import date, datetime, timezone
from pathlib import Path
import sys
import unittest
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from ingestion.identity import fingerprint_checksums  # noqa: E402
from silver_fakes import BaseSilverTestCase  # noqa: E402
from transform.silver.pipeline import SilverPipeline  # noqa: E402

TS = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
COLUMNS = ["customer_id", "first_name", "last_name", "email", "country", "created_at",
           "tenant_id", "dataset", "source_file", "ingested_at"]


def customers(spark, *ids):
    rows = [(i, "Ali", "Hassan", f"{i.lower()}@example.com", "Egypt", date(2026, 1, 1), "t1", "customers", "c.csv", TS) for i in ids]
    return spark.createDataFrame(rows, COLUMNS)


class TestSilverUsesSnapshots(BaseSilverTestCase):
    def pipeline(self):
        return SilverPipeline(config=self.config, manifest_repo=self.manifest_repo, silver_repo=self.silver_repo,
                              s3_storage=self.s3, spark=self.spark)

    def land(self, run_id, checksum, *ids):
        self.mark_bronze_passed(run_id)
        self.publish_bronze_df(run_id, "t1", "customers", customers(self.spark, *ids), checksum=checksum)

    def run_silver(self, pipeline, run_id):
        report = pipeline.run(run_id)
        return report.dataset_summaries[0], next(
            v for k, v in self.silver_repo.dataset_outputs.items() if k[0] == report.silver_run_id)

    def published_ids(self, output):
        """The customer ids that are physically on S3 for this output (what a reader would load)."""
        df = self.spark.read.parquet(str(self.s3_root / output["silver_s3_prefix"]))
        return sorted(r["customer_id"] for r in df.collect())

    def test_going_back_to_earlier_content_rebuilds_it_instead_of_trusting_an_old_record(self):
        """Silver replaces a dataset's published files in place, so after A then B the files are B's.
        Going back to A must rebuild A; recording B's files as A's output would be silent corruption."""
        pipeline = self.pipeline()
        self.land("run_a1", "chk_A", "C1")
        a1, out_a1 = self.run_silver(pipeline, "run_a1")
        self.land("run_b", "chk_B", "C1", "C2")
        b, out_b = self.run_silver(pipeline, "run_b")
        self.assertEqual(self.published_ids(out_b), ["C1", "C2"])
        self.land("run_a2", "chk_A", "C1")
        a2, out_a2 = self.run_silver(pipeline, "run_a2")

        self.assertEqual((a1.status, b.status, a2.status), ("SUCCESS", "SUCCESS", "SUCCESS"))
        self.assertEqual(self.published_ids(out_a2), ["C1"], "what is on S3 must be A's data, not B's")
        self.assertEqual(a2.accepted_rows, 1)

    def test_unchanged_content_is_still_skipped(self):
        pipeline = self.pipeline()
        self.land("run_1", "chk_A", "C1")
        self.run_silver(pipeline, "run_1")
        self.land("run_2", "chk_A", "C1")
        again, out_again = self.run_silver(pipeline, "run_2")
        self.assertEqual(again.status, "SKIPPED")
        self.assertEqual(out_again["snapshot_id"], fingerprint_checksums(["chk_A"]))

    def test_every_output_records_the_snapshot_it_was_built_from(self):
        pipeline = self.pipeline()
        self.land("run_a1", "chk_A", "C1")
        _, out_a = self.run_silver(pipeline, "run_a1")
        self.land("run_b", "chk_B", "C1", "C2")
        _, out_b = self.run_silver(pipeline, "run_b")
        self.land("run_a2", "chk_A", "C1")
        _, out_a_again = self.run_silver(pipeline, "run_a2")

        self.assertEqual(out_a["snapshot_id"], fingerprint_checksums(["chk_A"]))
        self.assertEqual(out_b["snapshot_id"], fingerprint_checksums(["chk_B"]))
        self.assertEqual(out_a_again["snapshot_id"], out_a["snapshot_id"])
        self.assertNotEqual(out_a["snapshot_id"], out_b["snapshot_id"])

    def test_a_reused_output_still_serves_as_the_reference_for_child_datasets(self):
        pipeline = self.pipeline()
        self.land("run_a1", "chk_A", "C1")
        self.run_silver(pipeline, "run_a1")
        self.land("run_b", "chk_B", "C1", "C2")
        self.run_silver(pipeline, "run_b")
        self.land("run_a2", "chk_A", "C1")
        report = pipeline.run("run_a2")
        self.assertEqual(report.status, "SUCCESS")
        self.assertEqual(report.total_cleaned_rows, 1)

    def test_without_snapshots_silver_falls_back_to_the_previous_behaviour(self):
        """Outputs that predate snapshots (or a run whose snapshot was never sealed) must keep working."""
        pipeline = self.pipeline()
        with mock.patch.object(self.silver_repo, "resolve_snapshot_id", return_value=None):
            self.land("run_a1", "chk_A", "C1")
            first, out_first = self.run_silver(pipeline, "run_a1")
            self.land("run_a1b", "chk_A", "C1")
            again, _ = self.run_silver(pipeline, "run_a1b")          # same content as the latest output: still skipped
            self.land("run_b", "chk_B", "C1", "C2")
            self.run_silver(pipeline, "run_b")
            self.land("run_a2", "chk_A", "C1")
            back, _ = self.run_silver(pipeline, "run_a2")            # rebuilt, exactly as with snapshots
        self.assertIsNone(out_first["snapshot_id"])
        self.assertEqual((first.status, again.status, back.status), ("SUCCESS", "SKIPPED", "SUCCESS"))


if __name__ == "__main__":
    unittest.main()
