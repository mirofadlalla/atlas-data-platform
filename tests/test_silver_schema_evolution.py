"""Tests for metadata-driven Schema Registry and Physical-to-Canonical resolution."""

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
from transform.silver.schema_registry import (  # noqa: E402
    SilverSchemaRegistry,
    extract_physical_schema,
)
from transform.silver.schema_resolver import (  # noqa: E402
    SchemaResolutionError,
    get_canonical_contract,
    resolve_to_canonical_schema,
)


class TestSilverSchemaEvolution(BaseSilverTestCase):
    def test_independent_tenant_schemas_and_additive_evolution(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        registry = SilverSchemaRegistry(self.manifest_repo)

        # tenant_001 orders baseline (5 source cols)
        df_t1 = self.spark.createDataFrame(
            [("O1", "C1", date(2026, 5, 1), "delivered", 100, "t1", "orders", "o.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        # tenant_003 orders evolved schema (adds currency, sales_channel, source_updated_at, custom_extra)
        df_t3 = self.spark.createDataFrame(
            [("O1", "C1", date(2026, 5, 1), "delivered", 100, "SAR", "mobile", date(2026, 5, 1), "vip", "t3", "orders", "o.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "currency", "sales_channel", "source_updated_at", "custom_extra", "tenant_id", "dataset", "source_file", "ingested_at"],
        )

        contract = get_canonical_contract("orders")
        r1 = registry.reconcile_schema("t1", "orders", extract_physical_schema(df_t1), contract.required_column_names)
        r3 = registry.reconcile_schema("t3", "orders", extract_physical_schema(df_t3), contract.required_column_names)
        self.assertEqual(r1.status, "REGISTERED_NEW")
        self.assertEqual(r3.status, "REGISTERED_NEW")
        self.assertNotEqual(r1.schema_hash, r3.schema_hash)

        # Resolve t1: missing optional columns filled with NULL
        res_t1 = resolve_to_canonical_schema(df_t1, "orders", r1, contract)
        self.assertEqual(set(res_t1.filled_optional_columns), {"currency", "sales_channel", "source_updated_at"})

        # Evolve t1 additively with a new unknown nullable column
        df_t1_v2 = self.spark.createDataFrame(
            [("O2", "C1", date(2026, 5, 2), "pending", 50, "promo_1", "t1", "orders", "o2.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "promo_code", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        r1_v2 = registry.reconcile_schema("t1", "orders", extract_physical_schema(df_t1_v2), contract.required_column_names)
        self.assertEqual(r1_v2.status, "ADDITIVE_EVOLUTION")
        self.assertEqual(r1_v2.schema_version, 2)
        self.assertEqual(r1_v2.added_columns, ["promo_code"])
        res_t1_v2 = resolve_to_canonical_schema(df_t1_v2, "orders", r1_v2, contract)
        self.assertIn("promo_code", res_t1_v2.preserved_extra_columns)

    def test_missing_required_column_and_incompatible_type_change_rejected(self):
        ts = datetime(2026, 12, 2, 10, 0, tzinfo=timezone.utc)
        registry = SilverSchemaRegistry(self.manifest_repo)

        # Missing required column total_amount
        df_missing_req = self.spark.createDataFrame(
            [("O1", "C1", date(2026, 5, 1), "delivered", "t1", "orders", "o.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        contract = get_canonical_contract("orders")
        r_req = registry.reconcile_schema("t1", "orders", extract_physical_schema(df_missing_req), contract.required_column_names)
        self.assertEqual(r_req.status, "INCOMPATIBLE")
        with self.assertRaises(SchemaResolutionError):
            resolve_to_canonical_schema(df_missing_req, "orders", r_req, contract)

        # Incompatible type change after baseline registration (total_amount BIGINT -> VARCHAR)
        df_base = self.spark.createDataFrame(
            [("O1", "C1", date(2026, 5, 1), "delivered", 100, "t1", "orders", "o.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        registry.reconcile_schema("t2", "orders", extract_physical_schema(df_base), contract.required_column_names)

        df_bad_type = self.spark.createDataFrame(
            [("O2", "C1", date(2026, 5, 1), "delivered", "not_a_number", "t2", "orders", "o2.csv", ts)],
            ["order_id", "customer_id", "order_date", "status", "total_amount", "tenant_id", "dataset", "source_file", "ingested_at"],
        )
        r_bad = registry.reconcile_schema("t2", "orders", extract_physical_schema(df_bad_type), contract.required_column_names)
        self.assertEqual(r_bad.status, "INCOMPATIBLE")
        self.assertEqual(r_bad.incompatible_type_changes[0]["column"], "total_amount")

        # Verify pipeline fails when an incompatible schema reaches Silver
        run_id = "run_bad_type"
        self.mark_bronze_passed(run_id)
        self.publish_bronze_df(run_id, "t2", "orders", df_bad_type)
        pipeline = SilverPipeline(
            config=self.config,
            manifest_repo=self.manifest_repo,
            silver_repo=self.silver_repo,
            s3_storage=self.s3,
            spark=self.spark,
        )
        with self.assertRaises(SilverPipelineError):
            pipeline.run(run_id)


if __name__ == "__main__":
    unittest.main()
