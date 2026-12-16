"""The approved contract (or an explicitly enabled pack) defines a dataset's schema; its name never does."""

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
from silver_fakes import BaseSilverTestCase, ecommerce_pack  # noqa: E402
from transform.silver import schema_resolver  # noqa: E402
from transform.silver.pipeline import SilverPipeline, SilverPipelineError  # noqa: E402
from transform.silver.schema_registry import SchemaEvolutionReport  # noqa: E402

NOW = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)

# "orders" here is a staffing roster: nothing e-commerce about it, and no customer_id column
ROSTER = ["shift_id,worker,hours"] + [f"S{i},Worker {i},{4 + i % 5}" for i in range(400)] + ["S-BAD,Worker X,abc"]
INVOICES = ["invoice_id,amount"] + [f"I{i},{i}.25" for i in range(400)]


class TestContractIsTheSchema(BaseSilverTestCase):
    def _pipeline(self, **kwargs):
        return SilverPipeline(
            config=self.config, manifest_repo=self.manifest_repo, silver_repo=self.silver_repo,
            s3_storage=self.s3, spark=self.spark, rule_specs=kwargs.pop("rule_specs", {}), **kwargs,
        )

    def _land(self, run_id, name, lines, pk):
        """Land one csv as Bronze and return its approved-style contract."""
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "tenant_id=acme" / f"{name}.csv"
            src.parent.mkdir(parents=True)
            src.write_text("\n".join(lines) + "\n")
            unit = list(discover(Path(tmp)))[0]
            parquet = self.tmp_dir / "land" / f"{name}.parquet"
            convert_to_parquet(unit, parquet, NOW, GateLimits())
            profile = profile_parquet(parquet, "acme", name)
            inference = classify_tenant("acme", {name: DatasetInput(parquet, profile)})
            contract = build_contract("acme", name, profile, inference["datasets"][name], [])
            contract["dataset"]["primary_key"] = [pk]
            contract["rules"] = generate_rules(contract["columns"], [pk], None, [], {})
            self.mark_bronze_passed(run_id)
            self.publish_bronze_df(run_id, "acme", name, self.spark.read.parquet(str(parquet)))
        return contract

    # --- a dataset named "orders" is just a dataset -------------------------------------------
    def test_orders_with_a_non_ecommerce_shape_is_processed_from_its_contract(self):
        contract = self._land("run_roster", "orders", ROSTER, "shift_id")
        report = self._pipeline(contract_provider=lambda t, d: contract).run("run_roster")

        self.assertEqual(report.status, "SUCCESS", [s.error_message for s in report.dataset_summaries])
        s = report.dataset_summaries[0]
        self.assertEqual(s.input_rows, 401)
        self.assertEqual(s.rejected_rows, 1)                 # hours='abc' fails the contract's type
        self.assertIn("CAST_FAILED:hours", s.rule_rejection_counts)
        columns = self.spark.read.parquet(str(self.s3_root / s.silver_s3_prefix)).columns
        self.assertIn("shift_id", columns)
        self.assertIn("worker", columns)
        self.assertNotIn("customer_id", columns)             # nothing e-commerce was imposed on it

    def test_the_same_dataset_fails_when_the_ecommerce_pack_is_enabled(self):
        # proves the e-commerce schema now only applies when someone opts in
        contract = self._land("run_roster2", "orders", ROSTER, "shift_id")
        with self.assertRaises(SilverPipelineError):
            self._pipeline(rule_specs=ecommerce_pack(), contract_provider=lambda t, d: contract).run("run_roster2")

    # --- no approved contract -----------------------------------------------------------------
    def test_dataset_without_a_contract_is_skipped_when_contracts_are_required(self):
        contract = self._land("run_mix", "invoices", INVOICES, "invoice_id")
        self._land("run_mix", "orders", ROSTER, "shift_id")
        report = self._pipeline(
            require_contract=True, contract_provider=lambda t, d: contract if d == "invoices" else None
        ).run("run_mix")

        by_name = {s.dataset: s for s in report.dataset_summaries}
        self.assertEqual(report.status, "SUCCESS")
        self.assertEqual(by_name["invoices"].status, "SUCCESS")
        self.assertEqual(by_name["orders"].status, "SKIPPED_NO_CONTRACT")
        self.assertIn("approved contract", by_name["orders"].error_message)
        self.assertEqual(by_name["orders"].input_rows, 0)
        self.assertIsNone(by_name["orders"].silver_s3_prefix)
        recorded = sorted(key[2] for key in self.silver_repo.dataset_outputs)
        self.assertEqual(recorded, ["invoices"])  # the DB only allows SUCCESS/SKIPPED/FAILED rows

    def test_run_fails_clearly_when_no_dataset_has_a_contract(self):
        self._land("run_none", "orders", ROSTER, "shift_id")
        with self.assertRaises(SilverPipelineError) as ctx:
            self._pipeline(require_contract=True, contract_provider=lambda t, d: None).run("run_none")
        self.assertIn("approved contract", str(ctx.exception))

    def test_default_still_processes_unknown_datasets_generically(self):
        self._land("run_generic", "orders", ROSTER, "shift_id")
        report = self._pipeline().run("run_generic")
        self.assertEqual(report.status, "SUCCESS")
        self.assertEqual(report.dataset_summaries[0].accepted_rows, 401)

    def test_a_pack_alone_counts_as_a_definition(self):
        # no contract, but the opted-in pack defines the dataset, so it is not skipped
        lines = ["customer_id,first_name"] + [f"C{i},Name {i}" for i in range(50)]
        self._land("run_pack", "customers", lines, "customer_id")
        report = self._pipeline(rule_specs=ecommerce_pack(), require_contract=True,
                                contract_provider=lambda t, d: None).run("run_pack")
        self.assertEqual(report.dataset_summaries[0].status, "SUCCESS")


class TestResolverHasNoBuiltInSchemas(BaseSilverTestCase):
    def _df(self, columns):
        row = tuple("x" for _ in columns) + ("acme", "orders", "f.csv", NOW)
        return self.spark.createDataFrame([row], list(columns) + ["tenant_id", "dataset", "source_file", "ingested_at"])

    def test_there_is_no_name_keyed_schema_table(self):
        self.assertFalse(hasattr(schema_resolver, "CANONICAL_CONTRACTS"))
        self.assertFalse(hasattr(schema_resolver, "get_canonical_contract"))

    def test_without_a_contract_nothing_is_required_or_cast(self):
        df = self._df(["shift_id", "order_date"])        # "order_date" is just a string here
        report = SchemaEvolutionReport("NEW_SCHEMA", 1, "h", [])
        resolved = schema_resolver.resolve_to_canonical_schema(df, "orders", report)
        self.assertEqual(dict(resolved.df.dtypes)["order_date"], "string")
        self.assertEqual(resolved.contract.required_column_names, [])

    def test_columns_from_a_pack_build_a_typed_contract(self):
        spec = ecommerce_pack()["orders"]
        contract = schema_resolver.canonical_contract_from_columns("orders", spec.columns)
        self.assertIn("customer_id", contract.required_column_names)
        types = {c.name: c.data_type.simpleString() for c in contract.columns}
        self.assertEqual(types["order_date"], "date")
        self.assertEqual(types["total_amount"], "decimal(18,2)")


if __name__ == "__main__":
    unittest.main()
