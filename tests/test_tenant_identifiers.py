"""Physical ClickHouse names must be unique per tenant id and safe as identifiers."""

import re
import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from serving import ddl  # noqa: E402

COLLIDING = [
    ("acme-corp", "acme_corp"),
    ("acme corp", "acme.corp"),
    ("Tenant-001", "tenant_001"),     # case is part of the id
    ("a--b", "a_b"),
    ("tenant 1", "tenant_1"),
]


class TestTenantIdentifiers(unittest.TestCase):
    def test_distinct_tenant_ids_never_share_a_database_or_user(self):
        for a, b in COLLIDING:
            with self.subTest(a=a, b=b):
                self.assertNotEqual(ddl.tenant_db(a), ddl.tenant_db(b))
                self.assertNotEqual(ddl.agent_user(a), ddl.agent_user(b))

    def test_names_are_deterministic(self):
        self.assertEqual(ddl.tenant_db("acme"), ddl.tenant_db("acme"))
        self.assertEqual(ddl.agent_user("acme"), ddl.agent_user("acme"))

    def test_names_are_ascii_identifiers_with_expected_prefixes(self):
        for tenant in ("acme", "شركة النور", "x" * 500, "a/b\\c'd`e", "🙂"):
            with self.subTest(tenant=tenant):
                db, user = ddl.tenant_db(tenant), ddl.agent_user(tenant)
                self.assertRegex(db, r"^atlas_t_[a-z0-9_]+$")
                self.assertRegex(user, r"^agent_[a-z0-9_]+$")
                self.assertLessEqual(len(db), 64)
                self.assertLessEqual(len(user) + len("_pii"), 64)

    def test_non_latin_tenants_do_not_collapse_to_one_name(self):
        self.assertNotEqual(ddl.tenant_db("شركة النور"), ddl.tenant_db("شركة الأمل"))

    def test_readable_slug_is_kept_for_ascii_ids(self):
        self.assertTrue(ddl.tenant_db("acme-corp").startswith("atlas_t_acme_corp_"))

    def test_empty_or_non_string_tenant_is_rejected(self):
        for bad in ("", "   ", None):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    ddl.tenant_db(bad)
                with self.assertRaises(ValueError):
                    ddl.agent_user(bad)

    def test_pii_user_name_cannot_equal_another_tenants_agent_user(self):
        base = ddl.agent_user("acme")
        self.assertNotEqual(f"{base}_pii", ddl.agent_user("acme_pii"))


if __name__ == "__main__":
    unittest.main()
