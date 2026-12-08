"""Contract change policy (plan change 4, "Who approves what").

``reconcile`` first stabilises a freshly built contract against the approved one
(so profiling noise cannot flip types or roles), then ``diff_contracts`` lists
every change and ``decide`` turns that list into a status:

* first contract for a dataset            -> proposed (a person reviews once)
* new column                              -> auto
* optional column disappears              -> auto, column kept and filled with NULL
* key or required column disappears       -> hold
* safe type widening (integer -> decimal) -> auto
* incompatible type change                -> hold
* key change / role change on key or measure -> hold
* a learned rule moves observe -> enforce -> hold (never auto)
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import re
from typing import Any, Dict, List, Optional, Tuple

from ingestion.contracts.builder import MEASURE_ROLES, canonical_hash

AUTO = "auto"
HOLD = "hold"

PROTECTED_ROLES = MEASURE_ROLES | {"identifier"}
ROLE_FLIP_MIN_CONFIDENCE = 0.75  # a new role must be this sure to replace an approved one

_DECIMAL = re.compile(r"^DECIMAL\((\d+),\s*(\d+)\)$")


@dataclass
class Change:
    kind: str
    column: Optional[str]
    handling: str  # auto | hold
    detail: str

    def to_dict(self) -> Dict[str, Any]:
        return {"kind": self.kind, "column": self.column, "handling": self.handling, "detail": self.detail}


@dataclass
class Decision:
    status: str  # approved | proposed
    changes: List[Change] = field(default_factory=list)
    held: List[str] = field(default_factory=list)
    reason: str = ""

    @property
    def unchanged(self) -> bool:
        return not self.changes


# --------------------------------------------------------------------------
# types
# --------------------------------------------------------------------------

def _decimal(t: str) -> Optional[Tuple[int, int]]:
    m = _DECIMAL.match(t.upper().replace(" ", ""))
    return (int(m.group(1)), int(m.group(2))) if m else None


def type_covers(old: str, new: str) -> bool:
    """True when every value of ``new`` fits in ``old`` (old can stay as the contract type)."""
    o, n = old.upper(), new.upper()
    if o == n:
        return True
    od, nd = _decimal(o), _decimal(n)
    if od and nd:
        return od[1] >= nd[1] and (od[0] - od[1]) >= (nd[0] - nd[1])
    if od and n in {"BIGINT", "INTEGER", "SMALLINT", "TINYINT"}:
        return od[0] - od[1] >= 15  # integers up to 15 digits fit; larger ones are not seen in practice
    if o == "BIGINT" and n in {"INTEGER", "SMALLINT", "TINYINT"}:
        return True
    if o == "TIMESTAMP" and n == "DATE":
        return True
    return False


def is_safe_widening(old: str, new: str) -> bool:
    """New type is wider than old and loses nothing (integer -> decimal, decimal grows, date -> timestamp)."""
    if old.upper() == new.upper():
        return False
    return type_covers(new, old)


# --------------------------------------------------------------------------
# reconcile (stabilise a fresh build against the approved contract)
# --------------------------------------------------------------------------

def reconcile(approved: Dict[str, Any], fresh: Dict[str, Any]) -> Dict[str, Any]:
    """Return ``fresh`` adjusted to avoid noise: keep covering types and confident roles,
    carry forward optional columns that vanished (as absent), keep approved rule states and descriptions."""
    new = json.loads(json.dumps(fresh))
    old_cols = {c["name"]: c for c in approved["columns"]}
    new_cols = {c["name"]: c for c in new["columns"]}
    old_pk = set(approved["dataset"]["primary_key"])

    for name, col in new_cols.items():
        old = old_cols.get(name)
        if not old:
            continue
        if type_covers(old["target_type"], col["target_type"]):
            col["target_type"] = old["target_type"]
            if old.get("parse"):
                col["parse"] = old["parse"]
        if col["role"] != old["role"] and (col["confidence"] < ROLE_FLIP_MIN_CONFIDENCE or old.get("overridden_by")):
            col["role"] = old["role"]
            col["confidence"] = old.get("confidence", col["confidence"])
        if old.get("description"):
            col["description"] = old["description"]
        if old.get("overridden_by"):
            col["pii"], col["overridden_by"] = old["pii"], old["overridden_by"]

    for name, old in old_cols.items():
        if name in new_cols:
            continue
        required = name in old_pk or not old.get("nullable", True)
        if not required:
            carried = dict(old)
            carried["absent_in_source"] = True
            carried["nullable"] = True
            new["columns"].append(carried)

    approved_rules = {r["id"]: r for r in approved["rules"]}
    for i, rule in enumerate(new["rules"]):
        prior = approved_rules.get(rule["id"])
        if prior and rule["type"] in {"value_range", "allowed_values", "foreign_key", "date_plausible"}:
            # learned parameters refresh, but the approved mode (observe/enforce) is never changed by a rebuild
            rule["mode"], rule["severity"] = prior["mode"], prior["severity"]
    new["contract_hash"] = canonical_hash(new)
    return new


# --------------------------------------------------------------------------
# diff
# --------------------------------------------------------------------------

def diff_contracts(old: Dict[str, Any], new: Dict[str, Any]) -> List[Change]:
    changes: List[Change] = []
    old_cols = {c["name"]: c for c in old["columns"]}
    new_cols = {c["name"]: c for c in new["columns"]}
    old_pk, new_pk = old["dataset"]["primary_key"], new["dataset"]["primary_key"]

    for name, col in new_cols.items():
        if name not in old_cols:
            changes.append(Change("column_added", name, AUTO, f"new column '{name}' ({col['target_type']}, role {col['role']})"))
            continue
        prev = old_cols[name]
        if prev.get("absent_in_source") and not col.get("absent_in_source"):
            changes.append(Change("column_returned", name, AUTO, f"column '{name}' is back in the source"))
        if prev["target_type"].upper() != col["target_type"].upper():
            if is_safe_widening(prev["target_type"], col["target_type"]):
                changes.append(Change("type_widened", name, AUTO, f"{prev['target_type']} -> {col['target_type']}"))
            else:
                changes.append(Change("type_incompatible", name, HOLD, f"{prev['target_type']} -> {col['target_type']}"))
        if prev["role"] != col["role"]:
            is_key = name in old_pk or name in new_pk
            protected = is_key or prev["role"] in PROTECTED_ROLES or col["role"] in PROTECTED_ROLES
            changes.append(Change("role_changed", name, HOLD if protected else AUTO, f"{prev['role']} -> {col['role']}"))

    for name, prev in old_cols.items():
        if name in new_cols:
            continue
        required = name in old_pk or not prev.get("nullable", True)
        if required:
            changes.append(Change("required_column_removed", name, HOLD, f"required column '{name}' is gone from the source"))
        else:
            changes.append(Change("optional_column_removed", name, AUTO, f"optional column '{name}' is gone; filled with NULL"))

    if set(old_pk) != set(new_pk):
        changes.append(Change("primary_key_changed", None, HOLD, f"{old_pk} -> {new_pk}"))

    old_rel = {(r["child_column"], r["parent_dataset"], r["parent_column"]) for r in old["relationships"]}
    new_rel = {(r["child_column"], r["parent_dataset"], r["parent_column"]) for r in new["relationships"]}
    for child, pds, pcol in sorted(new_rel - old_rel):
        changes.append(Change("relationship_added", child, AUTO, f"{child} -> {pds}.{pcol} (inferred, observe only)"))
    for child, pds, pcol in sorted(old_rel - new_rel):
        changes.append(Change("relationship_removed", child, AUTO, f"{child} -> {pds}.{pcol} no longer holds"))

    old_rules = {r["id"]: r for r in old["rules"]}
    for rule in new["rules"]:
        prior = old_rules.get(rule["id"])
        if prior and prior["mode"] == "observe" and rule["mode"] == "enforce":
            changes.append(Change("rule_promoted", rule.get("column"), HOLD, f"rule {rule['id']} observe -> enforce"))
    return changes


# --------------------------------------------------------------------------
# decision
# --------------------------------------------------------------------------

def unresolved_inputs(contract: Dict[str, Any]) -> List[str]:
    """Things a person must settle before the contract can be approved."""
    return [f"{c['name']}: {c['needs_input']}" for c in contract["columns"] if c.get("needs_input")]


def decide(approved: Optional[Dict[str, Any]], candidate: Dict[str, Any]) -> Decision:
    """Status for a candidate contract, given the currently approved one (or None)."""
    if approved is None:
        reasons = candidate.get("review_reasons", [])
        return Decision("proposed", [], [], "first contract for this dataset: needs one review" + (f" ({len(reasons)} flagged)" if reasons else ""))

    changes = diff_contracts(approved, candidate)
    if not changes:
        return Decision("approved", [], [], "no change")
    held = [f"{c.kind}: {c.detail}" for c in changes if c.handling == HOLD]
    pending = unresolved_inputs(candidate)
    if held or pending:
        return Decision("proposed", changes, held + [f"needs input: {p}" for p in pending], "held for approval")
    return Decision("approved", changes, [], "all changes are low-risk and auto-approved")
