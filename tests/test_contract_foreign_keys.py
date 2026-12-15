"""Contract-inferred foreign keys must reach the Silver engine for arbitrary datasets.

The contract builder emits ``parent_dataset``; the engine's rules use ``parent``.
These tests use dataset names that exist in no pack, so nothing here depends on e-commerce.
"""

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.contracts.builder import generate_rules  # noqa: E402
from transform.silver.engine.contract_spec import spec_from_contract  # noqa: E402
from transform.silver.engine.ordering import execution_order, failed_parents  # noqa: E402

COLUMNS = [
    {"name": "invoice_id", "target_type": "STRING", "role": "identifier", "nullable": False},
    {"name": "account_id", "target_type": "STRING", "role": "identifier", "nullable": True},
]


def _relationship(parent="accounts"):
    return {
        "child_column": "account_id", "parent_dataset": parent, "parent_column": "account_id",
        "containment": 0.99, "cardinality": "many_to_one", "confidence": 0.9, "evidence": {},
    }


def _contract(dataset, relationships):
    return {
        "dataset": {"name": dataset, "primary_key": [f"{dataset}_id"]},
        "columns": COLUMNS,
        "rules": generate_rules(COLUMNS, [f"{dataset}_id"], None, relationships, {}),
        "relationships": relationships,
    }


class TestContractForeignKeys(unittest.TestCase):
    def test_fk_rule_becomes_an_engine_rule_with_a_parent(self):
        spec = spec_from_contract(_contract("invoices", [_relationship()]))
        fk = [r for r in spec.rules if r.type == "foreign_key"]
        self.assertEqual(len(fk), 1)
        self.assertEqual(fk[0].params["parent"], "accounts")
        self.assertEqual(fk[0].params["parent_column"], "account_id")
        self.assertEqual(spec.parents, ["accounts"])

    def test_parents_run_before_children_for_arbitrary_names(self):
        specs = {
            "invoices": spec_from_contract(_contract("invoices", [_relationship("accounts")])),
            "accounts": spec_from_contract(_contract("accounts", [])),
        }
        self.assertEqual(execution_order(["invoices", "accounts"], specs), ["accounts", "invoices"])
        self.assertEqual(failed_parents("invoices", specs, ["accounts"]), ["accounts"])

    def test_cycle_does_not_raise_and_keeps_every_dataset(self):
        specs = {
            "a_items": spec_from_contract(_contract("a_items", [_relationship("b_items")])),
            "b_items": spec_from_contract(_contract("b_items", [_relationship("a_items")])),
        }
        self.assertEqual(sorted(execution_order(["a_items", "b_items"], specs)), ["a_items", "b_items"])

    def test_self_reference_is_not_its_own_blocker(self):
        specs = {"staff": spec_from_contract(_contract("staff", [_relationship("staff")]))}
        self.assertEqual(execution_order(["staff"], specs), ["staff"])


if __name__ == "__main__":
    unittest.main()
