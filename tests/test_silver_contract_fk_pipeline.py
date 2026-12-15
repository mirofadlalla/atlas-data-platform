"""End to end: a contract-inferred foreign key is enforced for datasets that no pack knows."""

from datetime import datetime, timezone
from pathlib import Path
import sys
import tempfile
import unittest

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR), str(PROJECT_ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

from ingestion.classification.classifier import DatasetInput, classify_tenant  # noqa: E402
from ingestion.contracts.builder import build_contract, generate_rules  # noqa: E402
from ingestion.ingestors.landing import GateLimits, convert_to_parquet, discover  # noqa: E402
from ingestion.profiling.profiler import profile_parquet  # noqa: E402
from silver_fakes import BaseSilverTestCase  # noqa: E402
from transform.silver.pipeline import SilverPipeline  # noqa: E402

NOW = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
FK = {
    "child_column": "account_id", "parent_dataset": "accounts", "parent_column": "account_id",
    "containment": 0.99, "cardinality": "many_to_one", "confidence": 0.9, "evidence": {},
}


class TestContractForeignKeyPipeline(BaseSilverTestCase):
    def test_orphan_child_row_is_flagged_for_non_ecommerce_datasets(self):
        accounts = ["account_id,name"] + [f"A{i},Name {i}" for i in range(400)]
        invoices = ["invoice_id,account_id,amount"] + [f"I{i},A{i % 400},{i}.50" for i in range(400)]
        invoices.append("I-ORPHAN,A-MISSING,9.00")

        with tempfile.TemporaryDirectory() as tmp:
            tenant_dir = Path(tmp) / "tenant_id=acme"
            tenant_dir.mkdir()
            (tenant_dir / "accounts.csv").write_text("\n".join(accounts) + "\n")
            (tenant_dir / "invoices.csv").write_text("\n".join(invoices) + "\n")
            units = {u.dataset: u for u in discover(Path(tmp))}

            parquets, contracts = {}, {}
            self.mark_bronze_passed("run_fk")
            for name, unit in units.items():
                parquet = self.tmp_dir / "fk" / f"{name}.parquet"
                convert_to_parquet(unit, parquet, NOW, GateLimits())
                profile = profile_parquet(parquet, "acme", name)
                inference = classify_tenant("acme", {name: DatasetInput(parquet, profile)})
                rels = [FK] if name == "invoices" else []
                contract = build_contract("acme", name, profile, inference["datasets"][name], rels)
                pk = [f"{name[:-1]}_id"] if name != "accounts" else ["account_id"]
                contract["dataset"]["primary_key"] = pk
                contract["rules"] = generate_rules(contract["columns"], pk, None, rels, {})
                contracts[name] = contract
                self.publish_bronze_df("run_fk", "acme", name, self.spark.read.parquet(str(parquet)))

            pipeline = SilverPipeline(
                config=self.config, manifest_repo=self.manifest_repo, silver_repo=self.silver_repo,
                s3_storage=self.s3, spark=self.spark, rule_specs={},
                contract_provider=lambda t, d: contracts.get(d),
            )
            report = pipeline.run("run_fk")

        self.assertEqual(report.status, "SUCCESS", [s.error_message for s in report.dataset_summaries])
        by_name = {s.dataset: s for s in report.dataset_summaries}
        self.assertEqual([s.dataset for s in report.dataset_summaries][0], "accounts")  # parent first
        self.assertEqual(by_name["invoices"].soft_rule_counts.get("FK:account_id->accounts.account_id"), 1)


if __name__ == "__main__":
    unittest.main()
