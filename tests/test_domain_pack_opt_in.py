"""Domain packs are opt-in. A dataset's *name* must never choose its Silver behaviour."""

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(TESTS_DIR), str(PROJECT_ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

from silver_fakes import BaseSilverTestCase  # noqa: E402
from transform.silver.engine.spec import domain_pack_from_env, load_pack  # noqa: E402
from transform.silver.pipeline import SilverPipeline  # noqa: E402
from transform.silver.transformations import apply_dataset_transformation  # noqa: E402

ECOMMERCE_PACK = PROJECT_ROOT / "examples" / "ecommerce" / "packs" / "ecommerce.yaml"

MINIMAL_PACK = """
pack: tiny
datasets:
  widgets:
    key: [widget_id]
    rules:
      - {id: W_REQ, type: required, column: widget_id}
"""


class TestPackSelection(unittest.TestCase):
    def test_no_pack_is_the_default(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ATLAS_DOMAIN_PACK", None)
            self.assertEqual(domain_pack_from_env(), {})

    def test_blank_and_none_mean_no_pack(self):
        for value in ("", "  ", "none", "NONE"):
            with self.subTest(value=value), mock.patch.dict(os.environ, {"ATLAS_DOMAIN_PACK": value}):
                self.assertEqual(domain_pack_from_env(), {})

    def test_pack_can_be_enabled_by_file_path(self):
        with mock.patch.dict(os.environ, {"ATLAS_DOMAIN_PACK": str(ECOMMERCE_PACK)}):
            specs = domain_pack_from_env()
        self.assertEqual(set(specs), {"customers", "products", "orders", "order_items", "returns"})
        self.assertEqual({s.pack for s in specs.values()}, {"ecommerce"})

    def test_relative_path_resolves_from_the_project_root(self):
        with mock.patch.dict(os.environ, {"ATLAS_DOMAIN_PACK": "examples/ecommerce/packs/ecommerce.yaml"}):
            old = os.getcwd()
            os.chdir(tempfile.gettempdir())
            try:
                self.assertIn("orders", domain_pack_from_env())
            finally:
                os.chdir(old)

    def test_pack_can_be_enabled_by_name_from_a_packs_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "tiny.yaml").write_text(MINIMAL_PACK)
            self.assertEqual(set(load_pack("tiny", packs_dir=Path(tmp))), {"widgets"})

    def test_unknown_pack_fails_loudly_instead_of_falling_back(self):
        with mock.patch.dict(os.environ, {"ATLAS_DOMAIN_PACK": "does_not_exist"}):
            with self.assertRaises(FileNotFoundError):
                domain_pack_from_env()
        with mock.patch.dict(os.environ, {"ATLAS_DOMAIN_PACK": "/nope/missing.yaml"}):
            with self.assertRaises(FileNotFoundError):
                domain_pack_from_env()

    def test_ecommerce_pack_is_not_shipped_inside_production_code(self):
        self.assertTrue(ECOMMERCE_PACK.exists())
        self.assertFalse((PROJECT_ROOT / "transform" / "silver" / "packs" / "ecommerce.yaml").exists())


class TestPipelineDoesNotDefaultToEcommerce(BaseSilverTestCase):
    def _pipeline(self, **kwargs):
        return SilverPipeline(
            config=self.config, manifest_repo=self.manifest_repo, silver_repo=self.silver_repo,
            s3_storage=self.s3, spark=self.spark, **kwargs,
        )

    def test_default_pipeline_loads_no_pack_and_no_legacy_code(self):
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("ATLAS_DOMAIN_PACK", None)
            os.environ.pop("ATLAS_SILVER_ENGINE", None)
            pipeline = self._pipeline()
        self.assertEqual(pipeline.pack_specs, {})
        self.assertFalse(pipeline.legacy_transformations)

    def test_env_var_enables_the_pack(self):
        with mock.patch.dict(os.environ, {"ATLAS_DOMAIN_PACK": str(ECOMMERCE_PACK)}):
            pipeline = self._pipeline()
        self.assertIn("orders", pipeline.pack_specs)

    def test_legacy_mode_is_explicit(self):
        with mock.patch.dict(os.environ, {"ATLAS_SILVER_ENGINE": "legacy"}):
            pipeline = self._pipeline()
        self.assertTrue(pipeline.legacy_transformations)
        self.assertEqual(pipeline.pack_specs, {})
        self.assertTrue(self._pipeline(legacy_transformations=True).legacy_transformations)

    def _transform(self, dataset, df, **kwargs):
        return apply_dataset_transformation(
            dataset=dataset, df=df, ingestion_run_id="r", transformation_version="t",
            schema_version=1, **kwargs,
        )

    def test_a_dataset_named_orders_gets_no_ecommerce_rules_without_a_spec(self):
        # "orders" here is a staffing roster; nothing about e-commerce applies to it
        df = self.spark.createDataFrame(
            [("a", "x", "acme", "f.csv"), ("b", "y", "acme", "f.csv"), ("b", "y", "acme", "f.csv")],
            ["shift_id", "worker", "tenant_id", "source_file"],
        )
        result = self._transform("orders", df)
        self.assertEqual(result.input_rows, 3)
        self.assertEqual(result.rejected_rows, 0)
        self.assertEqual(result.accepted_rows, 3)

    def test_legacy_code_still_runs_by_name_when_explicitly_requested(self):
        df = self.spark.createDataFrame(
            [("O1", "C1", "2026-01-01", "paid", 1000, "acme", "f.csv"),
             ("O2", None, "2026-01-02", "paid", 500, "acme", "f.csv")],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "tenant_id", "source_file"],
        )
        generic = self._transform("orders", df)
        legacy = self._transform("orders", df, legacy=True)
        self.assertEqual(generic.rejected_rows, 0)
        self.assertGreater(legacy.rejected_rows, 0)   # missing customer_id is a legacy hard rule


if __name__ == "__main__":
    unittest.main()
