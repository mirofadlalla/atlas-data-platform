"""Draft contract builder (plan change 4).

Turns a dataset's profile, its column roles and its relationships into one JSON
contract: per column (source name, clean name, target type, role, nullability,
PII class, description, evidence) and per dataset (primary key, deduplication
ordering column, relationships, quality rules, load mode, status).

The contract is data. Nothing here touches the lake; the generic Silver engine
(change 5) will compile it. Quality rules are generated from roles using fixed
templates. Rules learned from the data (ranges, value sets, inferred foreign
keys) always start in ``observe`` mode and need approval to ``enforce``.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from typing import Any, Dict, List, Optional

CONTRACT_SCHEMA_VERSION = 1

TEMPORAL_ROLES = {"updated_at", "created_at", "event_date"}
MEASURE_ROLES = {"amount", "quantity", "measure", "ratio"}
PII_BY_ROLE = {
    "email": "contact",
    "phone": "contact",
    "birth_date": "sensitive",
    "name": "personal",
    "location_text": "personal",
}
BOOLEAN_TRUE = ["true", "yes", "y", "t", "1"]
BOOLEAN_FALSE = ["false", "no", "n", "f", "0"]
DEFAULT_DATE_BOUNDS = {"not_before": "1990-01-01", "not_after": "today+1d"}


# --------------------------------------------------------------------------
# types
# --------------------------------------------------------------------------

def target_type(profile_col: Dict[str, Any]) -> Dict[str, Any]:
    """Decide the contract type of one column from its profile; returns type plus parse hints."""
    itype = (profile_col.get("inferred_type") or "VARCHAR").upper()
    hints: Dict[str, Any] = {}
    if itype == "DECIMAL":
        scale = int(profile_col.get("scale") or 0)
        precision = int(profile_col.get("precision") or 0)
        # headroom so a slightly larger value in the next file does not change the type
        precision = min(38, max(18, precision + 4))
        scale = min(scale, precision)
        if profile_col.get("decimal_separator") == ",":
            hints["decimal_separator"] = ","
            if scale == 0:
                scale = 4  # the profiler does not measure scale for comma decimals yet; keep room, round nothing
        return {"target_type": f"DECIMAL({precision},{scale})", "parse": hints}
    if itype == "BOOLEAN":
        return {"target_type": "BOOLEAN", "parse": {"true_values": BOOLEAN_TRUE, "false_values": BOOLEAN_FALSE}}
    if itype == "DATE":
        order = profile_col.get("date_order")
        hints["date_order"] = None if order == "ambiguous" else order
        return {"target_type": "DATE", "parse": hints}
    if itype == "TIMESTAMP":
        return {"target_type": "TIMESTAMP", "parse": hints}
    if itype in {"VARCHAR", "EMPTY"}:
        return {"target_type": "STRING", "parse": hints}
    return {"target_type": itype, "parse": hints}  # native types pass through (INTEGER, DOUBLE, ...)


# --------------------------------------------------------------------------
# rules
# --------------------------------------------------------------------------

def _rule(rule_id: str, rtype: str, column: Optional[str], severity: str, mode: str, **params: Any) -> Dict[str, Any]:
    rule = {"id": rule_id, "type": rtype, "column": column, "severity": severity, "mode": mode}
    if params:
        rule["params"] = params
    return rule


def generate_rules(
    columns: List[Dict[str, Any]],
    primary_key: List[str],
    dedup_order: Optional[str],
    relationships: List[Dict[str, Any]],
    profile_cols: Dict[str, Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Role-template rules. Hard rules quarantine rows; soft rules only record a metric."""
    rules: List[Dict[str, Any]] = []
    for col in columns:
        name, role, ttype = col["name"], col["role"], col["target_type"]
        prof = profile_cols.get(name, {})
        if col.get("absent_in_source") or role == "ignored":
            continue

        if ttype == "STRING":
            rules.append(_rule(f"TRIM_BLANK_NULL:{name}", "trim_blank_to_null", name, "always", "enforce"))
        else:
            rules.append(_rule(f"CAST_FAILED:{name}", "try_cast", name, "hard", "enforce", to=ttype, **col.get("parse", {})))

        if name in primary_key:
            rules.append(_rule(f"REQUIRED:{name}", "required", name, "hard", "enforce"))

        if role in MEASURE_ROLES and prof.get("numeric"):
            num = prof["numeric"]
            rules.append(_rule(f"RANGE:{name}", "value_range", name, "soft", "observe",
                               min=num.get("min"), max=num.get("max"), p01=num.get("p01"), p99=num.get("p99")))

        if role in {"category", "status", "category_code", "currency_code", "country_code"}:
            tops = prof.get("top_values")
            if tops and (prof.get("distinct_count") or 0) == len(tops):  # the list is the complete value set
                rules.append(_rule(f"VALUE_SET:{name}", "allowed_values", name, "soft", "observe",
                                   values=[t["value"] for t in tops], alert_on_new=True))

        if role in TEMPORAL_ROLES and ttype in {"DATE", "TIMESTAMP"}:
            rules.append(_rule(f"DATE_PLAUSIBLE:{name}", "date_plausible", name, "soft", "observe", **DEFAULT_DATE_BOUNDS))

    if primary_key:
        rules.append(_rule("DEDUP:" + "+".join(primary_key), "deduplicate", None, "always", "enforce",
                           key=primary_key, order_by=dedup_order or "_ingested_at", order="desc"))

    for rel in relationships:
        rules.append(_rule(f"FK:{rel['child_column']}->{rel['parent_dataset']}.{rel['parent_column']}",
                           "foreign_key", rel["child_column"], "soft", "observe",
                           parent_dataset=rel["parent_dataset"], parent_column=rel["parent_column"],
                           containment_at_inference=rel["containment"]))
    return rules


# --------------------------------------------------------------------------
# contract
# --------------------------------------------------------------------------

def canonical_hash(contract: Dict[str, Any]) -> str:
    """Hash of what the contract *means*; ignores version, status, timestamps and evidence."""
    core = {
        "columns": [
            {k: c.get(k) for k in ("source_name", "name", "target_type", "role", "nullable", "pii", "parse", "absent_in_source")}
            for c in contract["columns"]
        ],
        "dataset": {k: contract["dataset"].get(k) for k in ("primary_key", "dedup_order_column", "load_mode")},
        "relationships": sorted(
            (r["child_column"], r["parent_dataset"], r["parent_column"]) for r in contract["relationships"]
        ),
        "rules": sorted((r["id"], r["severity"], r["mode"], json.dumps(r.get("params", {}), sort_keys=True, default=str)) for r in contract["rules"]),
    }
    return hashlib.sha256(json.dumps(core, sort_keys=True, default=str).encode()).hexdigest()


def pick_dedup_order(columns: List[Dict[str, Any]]) -> Optional[str]:
    for wanted in ("updated_at", "created_at", "event_date"):
        for col in columns:
            if col["role"] == wanted and col["target_type"] in {"DATE", "TIMESTAMP"} and not col.get("absent_in_source"):
                return col["name"]
    return None


def build_contract(
    tenant_id: str,
    dataset: str,
    profile: Dict[str, Any],
    classification: Dict[str, Any],
    relationships: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """Build a draft contract for one dataset.

    ``classification`` is the dataset entry from the classifier: ``{"columns": {...}, "primary_key": {...}, "table_kind": {...}}``.
    ``relationships`` are the relationships where this dataset is the child.
    """
    relationships = relationships or []
    mapping: Dict[str, str] = (profile.get("source") or {}).get("column_mapping", {})
    profile_cols = {c["name"]: c for c in profile["columns"]}
    pk = classification["primary_key"]
    primary_key = list(pk.get("columns", []))
    review_reasons: List[str] = []

    columns: List[Dict[str, Any]] = []
    for pcol in profile["columns"]:
        name = pcol["name"]
        role_info = classification["columns"][name]
        typed = target_type(pcol)
        role = role_info["role"]
        confidence = role_info["confidence"]
        needs_review = role_info.get("needs_review", False)
        if role == "amount" and typed["target_type"] in {"BIGINT", "INTEGER"}:
            # money that happens to be whole numbers in this file must not lock the type to integers
            typed = {"target_type": "DECIMAL(18,2)", "parse": typed["parse"]}
        if role == "identifier" and role_info.get("foreign_key_to"):
            confidence, needs_review = max(confidence, 0.85), False  # measured join evidence settles the role
        entry: Dict[str, Any] = {
            "source_name": mapping.get(name, name),
            "name": name,
            "position": pcol["position"],
            "target_type": typed["target_type"],
            "role": role,
            "nullable": name not in primary_key,
            "pii": PII_BY_ROLE.get(role) or ("unclassified" if role_info.get("pii") else "none"),
            "description": "",
            "confidence": confidence,
            "evidence": role_info["evidence"] + (
                [f"joins to {role_info['foreign_key_to']}"] if role_info.get("foreign_key_to") else []
            ),
        }
        if typed["parse"]:
            entry["parse"] = typed["parse"]
        if pcol.get("parse_rate") is not None and pcol["parse_rate"] < 1.0:
            entry["parse_rate_at_inference"] = round(pcol["parse_rate"], 4)
        if role_info.get("foreign_key_to"):
            entry["foreign_key_to"] = role_info["foreign_key_to"]
        if needs_review:
            entry["needs_review"] = True
            review_reasons.append(f"{name}: low-confidence role '{role}' ({confidence})")
        if "ambiguous_date" in pcol.get("flags", []):
            entry["needs_input"] = "date_order"
            review_reasons.append(f"{name}: day-first or month-first cannot be decided from the data")
        columns.append(entry)

    if not primary_key:
        review_reasons.append("no primary key could be inferred")
    elif pk.get("confidence", 0) < 0.7:
        review_reasons.append(f"primary key confidence {pk.get('confidence')}")

    dedup_order = pick_dedup_order(columns)
    rules = generate_rules(columns, primary_key, dedup_order, relationships, profile_cols)

    contract: Dict[str, Any] = {
        "contract_schema_version": CONTRACT_SCHEMA_VERSION,
        "tenant_id": tenant_id,
        "dataset": {
            "name": dataset,
            "primary_key": primary_key,
            "primary_key_kind": pk.get("kind", "none"),
            "primary_key_evidence": pk.get("evidence", []),
            "dedup_order_column": dedup_order,
            "load_mode": "snapshot",
            "table_kind": (classification.get("table_kind") or {}).get("kind", "unknown"),
            "row_count_at_inference": profile["row_count"],
            "source_format": (profile.get("source") or {}).get("format"),
        },
        "columns": columns,
        "relationships": [
            {k: r[k] for k in ("child_column", "parent_dataset", "parent_column", "containment", "cardinality", "confidence", "evidence")}
            | {"status": "inferred"}
            for r in relationships
        ],
        "rules": rules,
        "review_reasons": review_reasons,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    contract["contract_hash"] = canonical_hash(contract)
    return contract


def apply_overrides(contract: Dict[str, Any], overrides: Dict[str, Dict[str, Any]], author: str) -> Dict[str, Any]:
    """Apply a person's edits to columns and regenerate dependent rules; returns a new contract dict.

    ``overrides`` is ``{column_name: {target_type|role|pii|description|date_order|nullable: value}}``.
    """
    allowed = {"target_type", "role", "pii", "description", "date_order", "nullable"}
    new = json.loads(json.dumps(contract))
    by_name = {c["name"]: c for c in new["columns"]}
    for col_name, edits in overrides.items():
        if col_name not in by_name:
            raise KeyError(f"unknown column '{col_name}'")
        bad = set(edits) - allowed
        if bad:
            raise ValueError(f"cannot override {sorted(bad)} on '{col_name}'")
        col = by_name[col_name]
        for key, value in edits.items():
            if key == "date_order":
                col.setdefault("parse", {})["date_order"] = value
                col.pop("needs_input", None)
            else:
                col[key] = value
        col["overridden_by"] = author
        col.pop("needs_review", None)
        col["confidence"] = 1.0
    new["rules"] = _regenerate_rules(new)
    new["review_reasons"] = [r for r in new["review_reasons"] if not any(r.startswith(f"{c}:") for c in overrides)]
    new["contract_hash"] = canonical_hash(new)
    return new


def _regenerate_rules(contract: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Rebuild rules after an edit, keeping every learned rule's mode and parameters where the rule still applies."""
    old_by_id = {r["id"]: r for r in contract["rules"]}
    pk = contract["dataset"]["primary_key"]
    fresh = generate_rules(
        contract["columns"], pk, contract["dataset"].get("dedup_order_column"),
        [{"child_column": r["child_column"], "parent_dataset": r["parent_dataset"], "parent_column": r["parent_column"],
          "containment": r["containment"]} for r in contract["relationships"]],
        {},
    )
    result = []
    for rule in fresh:
        previous = old_by_id.get(rule["id"])
        if previous and rule["type"] in {"value_range", "allowed_values", "foreign_key", "date_plausible"}:
            rule = previous  # keep learned parameters and approval state
        result.append(rule)
    for rid, previous in old_by_id.items():
        if previous["type"] in {"value_range", "allowed_values"} and rid not in {r["id"] for r in result}:
            col = next((c for c in contract["columns"] if c["name"] == previous["column"]), None)
            if col and not col.get("absent_in_source"):
                result.append(previous)
    return result


def promote_rule(contract: Dict[str, Any], rule_id: str) -> Dict[str, Any]:
    """Return a new contract where one learned rule moves from observe to enforce (needs approval)."""
    new = json.loads(json.dumps(contract))
    for rule in new["rules"]:
        if rule["id"] == rule_id:
            if rule["mode"] == "enforce":
                raise ValueError(f"rule {rule_id} is already enforced")
            rule["mode"] = "enforce"
            if rule["severity"] == "soft":
                rule["severity"] = "hard"
            break
    else:
        raise KeyError(f"no rule '{rule_id}'")
    new["contract_hash"] = canonical_hash(new)
    return new
