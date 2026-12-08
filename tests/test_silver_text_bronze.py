"""Regression: Silver must produce identical results from raw-faithful (all-text) Bronze
as it did from the legacy type-guessed Bronze, on the three synthetic tenants."""

from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import unittest

import duckdb

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR), str(PROJECT_ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

from ingestion.generators import generate_data  # noqa: E402
from ingestion.ingestors.landing import GateLimits, LandedUnit, convert_to_parquet, discover  # noqa: E402
from silver_fakes import BaseSilverTestCase  # noqa: E402
from transform.silver.pipeline import SilverPipeline  # noqa: E402

NOW = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)


def _legacy_parquet(unit: LandedUnit, out: Path) -> None:
    """What ingest_bronze did before: DuckDB read_csv_auto with guessed types."""
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        con.execute(
            f"""COPY (SELECT *, '{unit.tenant_id}' AS tenant_id, '{unit.dataset}' AS dataset,
                       '{unit.path.name}' AS source_file,
                       CAST('{NOW.isoformat()}' AS TIMESTAMPTZ) AS ingested_at
                FROM read_csv_auto('{unit.path}', header = true, hive_partitioning = false))
                TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)"""
        )


class TestSilverFromTextBronze(BaseSilverTestCase):
    def _run_silver(self, run_id, bronze_builder, units, workdir):
        self.mark_bronze_passed(run_id)
        for unit in units:
            parquet = workdir / unit.tenant_id / f"{unit.dataset}.parquet"
            bronze_builder(unit, parquet)
            df = self.spark.read.parquet(str(parquet))
            self.publish_bronze_df(run_id, unit.tenant_id, unit.dataset, df)
        pipeline = SilverPipeline(
            config=self.config,
            manifest_repo=self.manifest_repo,
            silver_repo=self.silver_repo,
            s3_storage=self.s3,
            spark=self.spark,
        )
        report = pipeline.run(run_id)
        return report

    @staticmethod
    def _summary(report):
        return {
            (s.tenant_id, s.dataset): (
                s.status, s.input_rows, s.accepted_rows, s.rejected_rows,
                s.deduplicated_rows, s.cleaned_rows, dict(sorted(s.rule_rejection_counts.items())),
            )
            for s in report.dataset_summaries
        }

    def test_text_bronze_matches_legacy_typed_bronze(self):
        with tempfile.TemporaryDirectory() as gen_dir:
            original = generate_data.BASE_DIR
            generate_data.BASE_DIR = Path(gen_dir)
            try:
                generate_data.main()
            finally:
                generate_data.BASE_DIR = original
            units = list(discover(Path(gen_dir)))
            self.assertEqual(len(units), 15)

            def new_builder(unit, out):
                convert_to_parquet(unit, out, NOW, GateLimits())

            legacy = self._run_silver("run_legacy", _legacy_parquet, units, self.tmp_dir / "b_legacy")
            self.assertEqual(legacy.status, "SUCCESS")
            legacy_summary = self._summary(legacy)

            self.tearDown()
            self.setUp()

            text = self._run_silver("run_text", new_builder, units, self.tmp_dir / "b_text")
            self.assertEqual(text.status, "SUCCESS", [s.error_message for s in text.dataset_summaries])
            self.assertEqual(self._summary(text), legacy_summary)
            self.assertEqual(
                (text.total_input_rows, text.total_accepted_rows, text.total_rejected_rows, text.total_deduplicated_rows),
                (legacy.total_input_rows, legacy.total_accepted_rows, legacy.total_rejected_rows, legacy.total_deduplicated_rows),
            )


if __name__ == "__main__":
    unittest.main()
