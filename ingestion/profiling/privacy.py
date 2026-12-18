"""Privacy rules for profiling: raw values are default-deny.

A profile is stored in Postgres, shown to reviewers and feeds the catalog, so it must not become a
second copy of the tenant's sensitive data. Nothing here proves a value is harmless; the rules only
decide when a column is *positively* safe to keep values for. Everything else keeps statistics only
(null rate, lengths, pattern shares, ranges) and records why its values were withheld.

Values are retained for a column only when all of these hold:

* its name carries no personal / contact hint and its values match no sensitive pattern;
* it is low-cardinality text (or a small integer code / flag), i.e. it looks categorical;
* every retained value is a single short word/code (no spaces) and matches no detector (email,
  phone, national id, card, IBAN, IP address, URL, long digit runs).

These are heuristics, not a guarantee: a person's name in a column called ``ref`` with few distinct
values would pass. The approved contract (a person reviews each first contract) and the serving
layer's restricted-column handling remain the controls; automated PII detection is never complete.
"""

from __future__ import annotations

import copy
import re
from typing import Any, Dict, Iterable, List, Optional, Tuple

MAX_RETAINED_VALUE_CHARS = 40
MAX_CODE_DISTINCT = 20           # small integer codes / flags only
INTEGER_TYPES = {"BIGINT", "INTEGER", "SMALLINT", "TINYINT", "HUGEINT"}

# --------------------------------------------------------------------------
# value patterns (Python side, for the few values we might retain)
# --------------------------------------------------------------------------
RE_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
RE_URL = re.compile(r"^https?://\S+$", re.IGNORECASE)
# Egyptian national id: century digit 2/3, yymmdd, 7 more digits
RE_NATIONAL_ID_EG = re.compile(r"^[23]\d{2}(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])\d{7}$")
RE_IBAN = re.compile(r"^[A-Z]{2}\d{2}[A-Z0-9]{11,30}$")
RE_IPV4 = re.compile(r"^(\d{1,3}\.){3}\d{1,3}$")
RE_PHONE_LIKE = re.compile(r"^\+?[\d\s\-()]{8,18}$")
RE_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _luhn_ok(digits: str) -> bool:
    total, flip = 0, False
    for ch in reversed(digits):
        d = int(ch)
        if flip:
            d *= 2
            if d > 9:
                d -= 9
        total += d
        flip = not flip
    return total % 10 == 0


def value_pii_kind(value: Any) -> Optional[str]:
    """Name the sensitive pattern a single value matches, or None."""
    text = str(value).strip()
    if not text:
        return None
    if RE_EMAIL.match(text):
        return "email"
    if RE_URL.match(text):
        return "url"
    compact = re.sub(r"[\s\-]", "", text)
    if RE_NATIONAL_ID_EG.match(compact):
        return "national_id"
    if RE_IBAN.match(compact.upper()) and len(compact) >= 15:
        return "iban"
    if RE_IPV4.match(text):
        return "ip_address"
    if compact.isdigit() and 13 <= len(compact) <= 19 and _luhn_ok(compact):
        return "card_number"
    if text.isdigit():
        return "long_digits" if len(text) >= 9 else None
    if RE_PHONE_LIKE.match(text) and not RE_ISO_DATE.match(text) and sum(c.isdigit() for c in text) >= 8:
        return "phone"
    return None


# --------------------------------------------------------------------------
# column-name hints (token based: "hotel" is not "tel")
# --------------------------------------------------------------------------
_HINT_TOKENS = {
    "email", "emails", "phone", "phones", "mobile", "tel", "telephone", "cell", "whatsapp", "fax",
    "ssn", "nid", "passport", "iban", "password", "pwd", "dob", "birth", "birthday", "birthdate",
    "address", "addr", "street", "firstname", "lastname", "fullname", "surname", "forename", "username",
}
# a token that merely *starts with* one of these (phonenumber, emailaddress, birthdate ...)
_HINT_PREFIXES = ("email", "phone", "mobile", "passport", "password", "address", "birth",
                  "firstname", "lastname", "fullname", "surname", "username", "nationalid")
_PERSON_ENTITIES = {
    "customer", "client", "patient", "employee", "user", "person", "staff", "student", "member",
    "guest", "driver", "passenger", "doctor", "owner", "holder", "beneficiary", "applicant",
}
_NAME_PARTS = {"first", "last", "full", "middle", "given", "family", "maiden", "sur"}
_ARABIC_HINTS = ("اسم", "هاتف", "تليفون", "موبايل", "جوال", "بريد", "عنوان", "قومي", "جواز", "ميلاد", "الاسم")


def _tokens(column_name: str) -> List[str]:
    spaced = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", column_name)
    return [t for t in re.split(r"[\W_]+", spaced.lower()) if t]


def name_pii_hint(column_name: str) -> Optional[str]:
    """Why a column *name* suggests personal or contact data, or None."""
    tokens = _tokens(column_name)
    joined = "".join(tokens)
    if any(h in joined for h in _ARABIC_HINTS):
        return "arabic_personal_term"
    token_set = set(tokens)
    for token in tokens:
        if token in _HINT_TOKENS or token.startswith(_HINT_PREFIXES):
            return token
    if "national" in token_set and token_set & {"id", "no", "number", "num"}:
        return "national_id"
    if "name" in token_set and token_set & (_PERSON_ENTITIES | _NAME_PARTS):
        return "person_name"
    if len(tokens) == 1 and tokens[0] in _PERSON_ENTITIES:
        return "person_entity"
    return None


# --------------------------------------------------------------------------
# retention decision
# --------------------------------------------------------------------------

def precheck_value_retention(
    *,
    name: str,
    inferred_type: str,
    distinct: int,
    non_null: int,
    flags: Iterable[str],
    low_cardinality: bool,
) -> Optional[str]:
    """Reason to withhold values for a column *before* reading any of them, or None to go on."""
    if name_pii_hint(name):
        return "pii_name_hint"
    if "pii_hint" in set(flags):
        return "pii_hint"
    if not low_cardinality:
        return "not_low_cardinality"
    itype = (inferred_type or "").upper()
    if itype in {"VARCHAR", "BOOLEAN"}:
        return None
    if itype in INTEGER_TYPES:
        return None if distinct <= MAX_CODE_DISTINCT else "numeric_not_a_code"
    return "not_categorical_type"


def check_values(values: Iterable[Any], max_chars: int = MAX_RETAINED_VALUE_CHARS) -> Optional[str]:
    """Reason to withhold a column's candidate values, judged on the values themselves."""
    for value in values:
        kind = value_pii_kind(value)
        if kind:
            return f"pii_value_pattern:{kind}"
        text = str(value)
        if len(text) > max_chars:
            return "long_values"
        if re.search(r"\s", text.strip()):
            return "multi_word_values"   # full names, addresses and free text are all multi-word
    return None


# --------------------------------------------------------------------------
# clean up profiles stored before this policy existed
# --------------------------------------------------------------------------

def scrub_legacy_profile(profile: Dict[str, Any]) -> Tuple[Dict[str, Any], bool]:
    """Apply the current policy to a stored profile: drop ``samples``, drop ``top_values`` that fail it.

    Returns ``(scrubbed_copy, changed)``. Running it again changes nothing.
    """
    scrubbed = copy.deepcopy(profile)
    changed = False
    for col in scrubbed.get("columns", []):
        if "samples" in col:
            del col["samples"]
            changed = True
        tops = col.get("top_values")
        if tops and "values_withheld" not in col:
            reason = precheck_value_retention(
                name=col.get("name", ""),
                inferred_type=col.get("inferred_type", ""),
                distinct=int(col.get("distinct_count") or 0),
                non_null=0,
                flags=col.get("flags", []),
                low_cardinality=True,   # a column that had top values was low-cardinality
            ) or check_values(t.get("value") for t in tops)
            if reason:
                del col["top_values"]
                col["values_withheld"] = reason
                changed = True
    if changed:
        scrubbed["privacy"] = {"values": "default_deny", "scrubbed_legacy": True}
    return scrubbed, changed
