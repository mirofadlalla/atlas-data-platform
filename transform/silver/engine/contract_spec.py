"""Compile an approved dataset contract into a DatasetSpec.

When a domain pack also covers the dataset, the pack wins on everything it already
states (required, min_value, allowed_values, pattern, foreign keys, key, casing,
tie-breakers) so its behaviour never doubles up; the contract adds what the pack
cannot know: ``CAST_FAILED`` rules for typed columns and the observe-mode learned rules.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from transform.silver.engine.spec import DatasetSpec, RuleSpec

CONTRACT_RULE_TYPES = {
    "required": "required",
    "try_cast": "cast_failed",
    "value_range": "value_range",
    "allowed_values": "allowed_values",
    "date_plausible": "date_plausible",
    "foreign_key": "foreign_key",
}


def _rule_from_contract(rule: Dict[str, Any]) -> Optional[RuleSpec]:
    rtype = CONTRACT_RULE_TYPES.get(rule["type"])
    if rtype is None or not rule.get("column"):
        return None  # trim_blank_to_null and deduplicate are always on in the shared engine
    params = dict(rule.get("params", {}))
    if rtype == "cast_failed":
        params = {"to": params.get("to")}
    if rtype == "allowed_values":
        params["null_ok"] = True  # learned value sets only flag new values, never missing ones
    if rtype == "foreign_key":
        # the contract names the parent ``parent_dataset``; the engine (and the packs) say ``parent``
        parent = params.pop("parent_dataset", None) or params.get("parent")
        if not parent or not params.get("parent_column"):
            return None  # an incomplete relationship cannot be enforced or ordered; skip, don't crash
        params["parent"] = parent
    return RuleSpec(
        id=rule["id"],
        type=rtype,
        column=rule["column"],
        severity=rule["severity"] if rule["severity"] in {"hard", "soft"} else "hard",
        mode=rule["mode"],
        params=params,
    )


def spec_from_contract(contract: Dict[str, Any], pack_spec: Optional[DatasetSpec] = None) -> DatasetSpec:
    name = contract["dataset"]["name"]
    contract_rules: List[RuleSpec] = [r for r in map(_rule_from_contract, contract["rules"]) if r]

    if pack_spec is None:
        order = contract["dataset"].get("dedup_order_column")
        return DatasetSpec(
            name=name,
            key_columns=tuple(contract["dataset"].get("primary_key", [])),
            rules=tuple(contract_rules),
            tie_breakers=(order,) if order else (),
        )

    pack_rule_ids = {r.id for r in pack_spec.rules}
    pack_covered = {(r.type, r.column) for r in pack_spec.rules}
    extra = [
        r for r in contract_rules
        if r.type == "cast_failed"
        or (r.mode == "observe" and r.id not in pack_rule_ids and (r.type, r.column) not in pack_covered)
    ]
    return DatasetSpec(
        name=name,
        key_columns=pack_spec.key_columns,
        rules=pack_spec.rules + tuple(extra),
        lowercase_cols=pack_spec.lowercase_cols,
        uppercase_cols=pack_spec.uppercase_cols,
        tie_breakers=pack_spec.tie_breakers,
        pack=pack_spec.pack,
        columns=pack_spec.columns,
    )
