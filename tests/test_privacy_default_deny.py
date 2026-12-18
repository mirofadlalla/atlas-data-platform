"""Raw values are default-deny: a profile keeps values only for columns provably categorical and safe."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.profiling import privacy  # noqa: E402
from ingestion.profiling.profiler import ProfileConfig, profile_parquet, profile_to_json  # noqa: E402

NATIONAL_IDS = ["29001011234567", "28505122345678", "30002283456789", "29512314567890"]


class TestValueDetectors(unittest.TestCase):
    def test_value_kinds(self):
        cases = {
            "a@b.com": "email",
            "+20 100 123 4567": "phone",
            "29001011234567": "national_id",
            "EG380019000500000000263180002": "iban",
            "192.168.1.20": "ip_address",
            "https://x.io/p?id=7": "url",
            "4111 1111 1111 1111": "card_number",     # passes Luhn
            "1234567890123": "long_digits",           # 13 digits, fails Luhn
        }
        for value, kind in cases.items():
            with self.subTest(value=value):
                self.assertEqual(privacy.value_pii_kind(value), kind)

    def test_ordinary_categorical_values_are_not_flagged(self):
        for value in ("paid", "EGP", "Cairo", "refunded", "0", "1", "A-12", "2026-01-02", "12.50"):
            with self.subTest(value=value):
                self.assertIsNone(privacy.value_pii_kind(value))


class TestNameHints(unittest.TestCase):
    def test_personal_and_contact_names_are_hinted(self):
        for name in ("first_name", "FirstName", "lastname", "customer_name", "patient_name", "full_name",
                     "email_address", "mobile", "phone_number", "national_id", "ssn", "dob", "birth_date",
                     "street_address", "iban", "passport_no", "customer", "الاسم", "رقم_الهاتف", "العنوان"):
            with self.subTest(name=name):
                self.assertIsNotNone(privacy.name_pii_hint(name))

    def test_business_names_are_not_hinted(self):
        for name in ("product_name", "category_name", "country_name", "hotel", "intelligence", "status",
                     "customer_country", "customer_id", "order_total", "telemetry", "international_flag"):
            with self.subTest(name=name):
                self.assertIsNone(privacy.name_pii_hint(name))


class TestRetentionDecision(unittest.TestCase):
    def decide(self, **kw):
        base = dict(name="status", inferred_type="VARCHAR", distinct=3, non_null=100, flags=[], low_cardinality=True)
        base.update(kw)
        return privacy.precheck_value_retention(**base)

    def test_categorical_text_is_allowed(self):
        self.assertIsNone(self.decide())

    def test_everything_else_is_denied_with_a_reason(self):
        self.assertEqual(self.decide(flags=["pii_hint"]), "pii_hint")
        self.assertEqual(self.decide(name="first_name"), "pii_name_hint")
        self.assertEqual(self.decide(low_cardinality=False), "not_low_cardinality")
        self.assertEqual(self.decide(inferred_type="DECIMAL"), "not_categorical_type")
        self.assertEqual(self.decide(inferred_type="DATE"), "not_categorical_type")
        self.assertEqual(self.decide(inferred_type="BIGINT", distinct=50), "numeric_not_a_code")

    def test_small_integer_codes_and_flags_are_allowed(self):
        self.assertIsNone(self.decide(inferred_type="BIGINT", distinct=2))

    def test_value_check_rejects_sensitive_or_long_values(self):
        self.assertIsNone(privacy.check_values(["paid", "open"]))
        self.assertEqual(privacy.check_values(["paid", "x@y.com"]), "pii_value_pattern:email")
        self.assertEqual(privacy.check_values(NATIONAL_IDS[:1]), "pii_value_pattern:national_id")
        self.assertEqual(privacy.check_values(["a" * 41]), "long_values")
        self.assertEqual(privacy.check_values(["Mona Hassan"]), "multi_word_values")
        self.assertEqual(privacy.check_values(["12 Tahrir St"]), "multi_word_values")


class ProfileHelper:
    def profile(self, select_sql, **cfg):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "t.parquet"
            with duckdb.connect() as con:
                con.execute(f"COPY ({select_sql}) TO '{path}' (FORMAT PARQUET)")
            result = profile_parquet(path, "acme", "t", ProfileConfig(**cfg))
        return {c["name"]: c for c in result["columns"]}, result


class TestProfilerKeepsNoRawValuesByDefault(ProfileHelper, unittest.TestCase):
    def test_samples_are_never_written(self):
        # a high-cardinality short text column used to be sampled; nothing reads samples, so they are gone
        rows = ", ".join(f"('CODE{i:04d}')" for i in range(300))
        cols, result = self.profile(f"SELECT * FROM (VALUES {rows}) t(code)")
        self.assertNotIn("samples", cols["code"])
        self.assertNotIn("CODE0001", profile_to_json(result))
        self.assertEqual(cols["code"]["values_withheld"], "not_low_cardinality")

    def test_unlabeled_national_id_column_is_flagged_and_withheld(self):
        rows = ", ".join(f"('{NATIONAL_IDS[i % 4]}')" for i in range(80))
        cols, result = self.profile(f"SELECT * FROM (VALUES {rows}) t(col_7)")
        c = cols["col_7"]
        self.assertIn("pii_hint", c["flags"])
        self.assertIn("national_id", c["patterns"])
        self.assertNotIn("top_values", c)
        self.assertEqual(c["values_withheld"], "pii_hint")
        for nid in NATIONAL_IDS:
            self.assertNotIn(nid, profile_to_json(result))

    def test_low_cardinality_person_names_are_withheld(self):
        rows = ", ".join(f"('{n}')" for n in ["Mona", "Omar", "Laila"] * 20)
        cols, result = self.profile(f"SELECT * FROM (VALUES {rows}) t(first_name)")
        self.assertNotIn("top_values", cols["first_name"])
        self.assertEqual(cols["first_name"]["values_withheld"], "pii_name_hint")
        self.assertNotIn("Laila", profile_to_json(result))

    def test_sensitive_values_in_an_innocent_column_are_withheld(self):
        rows = ", ".join(["('ali@mail.com')", "('sara@mail.com')", "('paid')"] * 20)
        cols, result = self.profile(f"SELECT * FROM (VALUES {rows}) t(contact_pref)")
        self.assertNotIn("top_values", cols["contact_pref"])
        self.assertNotIn("sara@mail.com", profile_to_json(result))

    def test_categorical_columns_still_keep_their_values(self):
        rows = ", ".join(f"('{s}', '{c}', '{f}')" for s, c, f in
                         [("paid", "EGP", "1"), ("open", "USD", "0"), ("paid", "EGP", "1"), ("open", "EGP", "0")] * 15)
        cols, _ = self.profile(f"SELECT * FROM (VALUES {rows}) t(status, currency, is_vip)")
        self.assertEqual({v["value"] for v in cols["status"]["top_values"]}, {"paid", "open"})
        self.assertEqual({v["value"] for v in cols["currency"]["top_values"]}, {"EGP", "USD"})
        self.assertEqual({v["value"] for v in cols["is_vip"]["top_values"]}, {"0", "1"})
        self.assertNotIn("values_withheld", cols["status"])

    def test_no_seeded_sensitive_value_survives_anywhere_in_the_stored_profile(self):
        secrets = ["Mona Hassan", "omar@corp.test", "29001011234567", "01001234567", "12 Tahrir St", "4111111111111111"]
        rows = ", ".join(f"({', '.join(repr(s) for s in secrets)})" for _ in range(40))
        cols, result = self.profile(
            f"SELECT * FROM (VALUES {rows}) t(c1, c2, c3, c4, c5, c6)")
        blob = profile_to_json(result)
        for secret in secrets:
            self.assertNotIn(secret, blob, f"{secret!r} leaked into the stored profile")


class TestNumericStatsDoNotLeakValues(ProfileHelper, unittest.TestCase):
    def test_long_numeric_identifiers_get_no_min_max_or_percentiles(self):
        rows = ", ".join(f"('{4111111111111111 + i * 7}')" for i in range(60))   # 16-digit numbers
        cols, result = self.profile(f"SELECT * FROM (VALUES {rows}) t(acct)")
        self.assertNotIn("numeric", cols["acct"])
        self.assertIn("long_numeric_identifier", cols["acct"]["flags"])
        self.assertNotIn("4111111111111111", profile_to_json(result))

    def test_ordinary_measures_keep_their_range(self):
        rows = ", ".join(f"('{i * 10}.50')" for i in range(1, 60))
        cols, _ = self.profile(f"SELECT * FROM (VALUES {rows}) t(amount)")
        self.assertEqual(cols["amount"]["numeric"]["min"], 10.5)
        self.assertEqual(cols["amount"]["numeric"]["max"], 590.5)

    def test_pii_columns_get_no_temporal_range(self):
        rows = ", ".join(f"('19{80 + i % 20}-0{1 + i % 9}-1{i % 9}')" for i in range(60))
        cols, result = self.profile(f"SELECT * FROM (VALUES {rows}) t(date_of_birth)")
        self.assertNotIn("temporal", cols["date_of_birth"])
        self.assertIn("pii_hint", cols["date_of_birth"]["flags"])


class TestScrubLegacyProfiles(unittest.TestCase):
    def legacy(self):
        return {"profile_version": 1, "columns": [
            {"name": "status", "inferred_type": "VARCHAR", "distinct_count": 2, "null_rate": 0.0,
             "top_values": [{"value": "paid", "count": 5}, {"value": "open", "count": 4}], "flags": []},
            {"name": "first_name", "inferred_type": "VARCHAR", "distinct_count": 3,
             "top_values": [{"value": "Mona", "count": 5}], "flags": []},
            {"name": "ref", "inferred_type": "VARCHAR", "samples": ["A1", "B2"], "flags": []},
            {"name": "col_9", "inferred_type": "VARCHAR", "distinct_count": 2,
             "top_values": [{"value": "29001011234567", "count": 3}], "flags": []},
        ]}

    def test_scrub_removes_samples_and_unsafe_top_values_but_keeps_safe_ones(self):
        scrubbed, changed = privacy.scrub_legacy_profile(self.legacy())
        by = {c["name"]: c for c in scrubbed["columns"]}
        self.assertTrue(changed)
        self.assertIn("top_values", by["status"])
        self.assertNotIn("top_values", by["first_name"])
        self.assertEqual(by["first_name"]["values_withheld"], "pii_name_hint")
        self.assertNotIn("samples", by["ref"])
        self.assertNotIn("top_values", by["col_9"])
        self.assertNotIn("29001011234567", json.dumps(scrubbed))

    def test_scrub_is_idempotent(self):
        once, _ = privacy.scrub_legacy_profile(self.legacy())
        twice, changed = privacy.scrub_legacy_profile(once)
        self.assertFalse(changed)
        self.assertEqual(once, twice)


if __name__ == "__main__":
    unittest.main()


class TestScrubScript(unittest.TestCase):
    def test_only_profiles_that_need_changes_are_returned(self):
        sys.path.insert(0, str(PROJECT_ROOT / "scripts"))
        import scrub_profiles

        dirty = {"columns": [{"name": "ref", "inferred_type": "VARCHAR", "samples": ["x"], "flags": []}]}
        clean = {"columns": [{"name": "status", "inferred_type": "VARCHAR", "flags": []}]}
        updates = scrub_profiles.scrub_rows([(1, dirty), (2, clean)])
        self.assertEqual([row_id for row_id, _ in updates], [1])
        self.assertNotIn("samples", updates[0][1]["columns"][0])

    def test_risky_learned_value_sets_are_reported_for_review(self):
        import scrub_profiles

        contract = {"rules": [
            {"type": "allowed_values", "column": "status", "params": {"values": ["paid", "open"]}},
            {"type": "allowed_values", "column": "first_name", "params": {"values": ["Mona", "Omar"]}},
            {"type": "allowed_values", "column": "grp", "params": {"values": ["Mona Hassan"]}},
            {"type": "required", "column": "id"},
        ]}
        found = dict(scrub_profiles.risky_value_sets(contract))
        self.assertEqual(found, {"first_name": "pii_name_hint", "grp": "multi_word_values"})
