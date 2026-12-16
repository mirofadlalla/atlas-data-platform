"""Silver engine: the e-commerce pack must reproduce the legacy transformations exactly,
and an approved contract must drive a dataset that has no hand-written code."""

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

from ingestion.classification.classifier import DatasetInput, classify_tenant  # noqa: E402
from ingestion.contracts.builder import build_contract, generate_rules  # noqa: E402
from examples.ecommerce import generate_data  # noqa: E402
from ingestion.ingestors.landing import GateLimits, LandedUnit, convert_to_parquet, discover  # noqa: E402
from ingestion.profiling.profiler import profile_parquet  # noqa: E402
from silver_fakes import BaseSilverTestCase  # noqa: E402
from transform.silver.engine.spec import load_pack  # noqa: E402
from transform.silver.pipeline import SilverPipeline  # noqa: E402

ECOMMERCE_PACK = PROJECT_ROOT / "examples" / "ecommerce" / "packs" / "ecommerce.yaml"

NOW = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)


class TestSilverEngine(BaseSilverTestCase):
    def _pipeline(self, **kwargs):
        return SilverPipeline(
            config=self.config,
            manifest_repo=self.manifest_repo,
            silver_repo=self.silver_repo,
            s3_storage=self.s3,
            spark=self.spark,
            **kwargs,
        )

    def _land(self, run_id, units, workdir):
        self.mark_bronze_passed(run_id)
        for unit in units:
            parquet = workdir / unit.tenant_id / f"{unit.dataset}.parquet"
            convert_to_parquet(unit, parquet, NOW, GateLimits())
            self.publish_bronze_df(run_id, unit.tenant_id, unit.dataset, self.spark.read.parquet(str(parquet)))

    @staticmethod
    def _summary(report):
        return {
            (s.tenant_id, s.dataset): (
                s.status, s.input_rows, s.accepted_rows, s.rejected_rows,
                s.deduplicated_rows, s.cleaned_rows, dict(sorted(s.rule_rejection_counts.items())),
            )
            for s in report.dataset_summaries
        }

    def test_pack_reproduces_legacy_counts_on_synthetic_tenants(self):
        with tempfile.TemporaryDirectory() as gen_dir:
            original = generate_data.BASE_DIR
            generate_data.BASE_DIR = Path(gen_dir)
            try:
                generate_data.main()
            finally:
                generate_data.BASE_DIR = original
            units = list(discover(Path(gen_dir)))

            self._land("run_legacy", units, self.tmp_dir / "b1")
            legacy = self._pipeline(legacy_transformations=True).run("run_legacy")  # original name-keyed code
            self.assertEqual(legacy.status, "SUCCESS")
            legacy_summary = self._summary(legacy)

            self.tearDown()
            self.setUp()

            self._land("run_engine", units, self.tmp_dir / "b2")
            engine = self._pipeline(rule_specs=load_pack(str(ECOMMERCE_PACK))).run("run_engine")  # opt-in e-commerce pack
            self.assertEqual(engine.status, "SUCCESS", [s.error_message for s in engine.dataset_summaries])
            self.assertEqual(self._summary(engine), legacy_summary)
            self.assertTrue(any(v[6] for v in legacy_summary.values()), "synthetic data should trigger some rules")

    def test_contract_drives_a_dataset_with_no_hand_written_code(self):
        rows = [
            ("INV-1", "10.50", "2026-01-02", "paid"),
            ("INV-2", "3.25", "2026-01-03", "open"),
            ("INV-3", "oops", "2026-01-04", "paid"),       # amount cannot be parsed -> CAST_FAILED
            ("INV-4", "7.00", "2026-01-05", "paid"),
            ("INV-4", "7.00", "2026-01-05", "paid"),       # duplicate key
            ("", "1.00", "2026-01-06", "open"),            # missing key
        ] + [(f"INV-{i}", "1.00", "2026-02-01", "paid") for i in range(10, 400)]
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "tenant_id=acme" / "invoices.csv"
            src.parent.mkdir(parents=True)
            src.write_text("invoice_id,amount,issued_on,status\n" + "\n".join(",".join(r) for r in rows) + "\n")
            unit = list(discover(Path(tmp)))[0]

            parquet = self.tmp_dir / "inv" / "invoices.parquet"
            convert_to_parquet(unit, parquet, NOW, GateLimits())
            profile = profile_parquet(parquet, "acme", "invoices")
            inference = classify_tenant("acme", {"invoices": DatasetInput(parquet, profile)})
            contract = build_contract("acme", "invoices", profile, inference["datasets"]["invoices"], [])

            self.assertEqual(
                next(c for c in contract["columns"] if c["name"] == "amount")["target_type"].split("(")[0], "DECIMAL"
            )
            # no clean key exists in this file (duplicate + blank), so a person sets it at review
            contract["dataset"]["primary_key"] = ["invoice_id"]
            contract["rules"] = generate_rules(
                contract["columns"], ["invoice_id"], contract["dataset"].get("dedup_order_column"), [], {}
            )

            self.mark_bronze_passed("run_c")
            self.publish_bronze_df("run_c", "acme", "invoices", self.spark.read.parquet(str(parquet)))
            report = self._pipeline(contract_provider=lambda t, d: contract if d == "invoices" else None).run("run_c")

        self.assertEqual(report.status, "SUCCESS", [s.error_message for s in report.dataset_summaries])
        s = report.dataset_summaries[0]
        self.assertEqual(s.input_rows, len(rows))
        self.assertEqual(s.rejected_rows, 2)  # unparseable amount, missing key
        self.assertIn("CAST_FAILED:amount", s.rule_rejection_counts)
        self.assertIn("REQUIRED:invoice_id", s.rule_rejection_counts)
        self.assertEqual(s.deduplicated_rows, 1)
        self.assertEqual(s.input_rows, s.accepted_rows + s.rejected_rows)


if __name__ == "__main__":
    unittest.main()
