"""Per-tenant semantic catalog (plan change 6).

Built from the approved contracts, the profiles and the generated serving objects.
It is what the agent plans with: tables, columns (type, role, unit, PII, range, top
values), join paths and the generated rollups ("metrics"), with synonyms so
"revenue" can reach ``total_amount``. Columns whose role was a low-confidence call are
marked ``assumed`` so the agent can say "I assumed X means Y".

Descriptions and synonyms here are rule-based drafts. A person (or a later LLM step that
only drafts text, never decides) can override them through ``overrides``.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Any, Dict, List, Optional, Set

from serving.ddl import CATEGORY_ROLES, MEASURE_ROLES, is_pii, join_view_specs, rollup_specs, safe_name, serving_columns, temporal_column

CATALOG_VERSION = 1
ASSUMED_BELOW = 0.7
MAX_TOP_VALUES = 20
MAX_VALUE_CHARS = 100

ROLE_SYNONYMS = {
    "amount": ["revenue", "sales", "amount", "value", "money", "spend", "price", "cost"],
    "quantity": ["quantity", "units", "qty", "count", "volume"],
    "measure": ["measure", "metric", "number"],
    "ratio": ["rate", "ratio", "percent", "percentage"],
    "created_at": ["created", "date", "when", "placed"],
    "event_date": ["date", "when", "day"],
    "updated_at": ["updated", "modified", "changed"],
    "status": ["status", "state", "stage"],
    "category": ["category", "type", "kind", "group"],
    "currency_code": ["currency"],
    "country_code": ["country"],
    "identifier": ["id", "identifier", "code", "key"],
    "name": ["name", "title", "label"],
    "flag": ["flag", "yes", "no"],
}


def _tokens(text: str) -> List[str]:
    return [t for t in re.split(r"[^\w]+|_", text.lower()) if t]


def _stem(token: str) -> str:
    if len(token) > 4 and token.endswith("ies"):
        return token[:-3] + "y"
    if len(token) > 3 and token.endswith("s") and not token.endswith("ss"):
        return token[:-1]
    return token


def _clip(value: Any) -> str:
    return str(value)[:MAX_VALUE_CHARS]


def _column_entry(col: Dict[str, Any], profile_col: Dict[str, Any], table_cols: List[Dict[str, Any]], overrides: Dict[str, Any]) -> Dict[str, Any]:
    role = col["role"]
    restricted = is_pii(col)
    entry: Dict[str, Any] = {
        "name": col["name"],
        "source_name": col.get("source_name", col["name"]),
        "type": col["target_type"],
        "role": role,
        "pii": col.get("pii", "none"),
        "restricted": restricted,
        "confidence": col.get("confidence"),
        "assumed": bool(col.get("needs_review") or (col.get("confidence") or 1.0) < ASSUMED_BELOW),
        "description": overrides.get("description") or col.get("description") or f"{role.replace('_', ' ')} column '{col['name']}'",
    }
    synonyms: Set[str] = set(_tokens(col["name"])) | {_stem(t) for t in _tokens(col["name"])}
    synonyms |= set(ROLE_SYNONYMS.get(role, []))
    synonyms |= set(overrides.get("synonyms", []))
    entry["synonyms"] = sorted(s for s in synonyms if len(s) > 1)

    if role == "amount":
        currency = next((c["name"] for c in table_cols if c["role"] == "currency_code"), None)
        if currency:
            entry["unit"] = f"currency given in column '{currency}'"
    if not restricted:
        numeric = profile_col.get("numeric")
        if numeric:
            entry["range"] = {"min": numeric.get("min"), "max": numeric.get("max")}
        temporal = profile_col.get("temporal")
        if temporal:
            entry["range"] = {"min": temporal.get("min"), "max": temporal.get("max")}
        tops = profile_col.get("top_values")
        if tops and role in CATEGORY_ROLES | {"flag", "category_code"}:
            entry["top_values"] = [_clip(t["value"]) for t in tops[:MAX_TOP_VALUES]]
    return entry


def build_catalog(
    tenant_id: str,
    contracts: Dict[str, Dict[str, Any]],
    profiles: Dict[str, Dict[str, Any]],
    loads: Optional[Dict[str, Dict[str, Any]]] = None,
    overrides: Optional[Dict[str, Any]] = None,
    max_rollups: int = 40,
) -> Dict[str, Any]:
    """Build the catalog for one tenant from approved contracts and stored profiles."""
    loads, overrides = loads or {}, overrides or {}
    rollups = rollup_specs(contracts, max_objects=max_rollups)
    views = join_view_specs(contracts)

    datasets: Dict[str, Any] = {}
    for name, contract in sorted(contracts.items()):
        profile = profiles.get(name, {"columns": [], "row_count": None})
        prof_cols = {c["name"]: c for c in profile.get("columns", [])}
        cols = serving_columns(contract)
        ds = contract["dataset"]
        pk = ds.get("primary_key", [])
        load = loads.get(name, {})
        datasets[name] = {
            "table": name,
            "kind": ds.get("table_kind", "unknown"),
            "description": (overrides.get(name, {}) or {}).get("description")
            or f"{ds.get('table_kind', 'unknown')} table; one row per {', '.join(pk) if pk else 'record'}",
            "grain": pk,
            "row_count": load.get("row_count", profile.get("row_count")),
            "freshness": load.get("loaded_at"),
            "snapshot_id": load.get("snapshot_id"),
            "temporal_column": temporal_column(contract),
            "columns": [
                _column_entry(c, prof_cols.get(c["name"], {}), cols, ((overrides.get(name) or {}).get("columns") or {}).get(c["name"], {}))
                for c in cols
            ],
        }

    relationships = [
        {
            "child": v["child"], "child_column": v["child_column"],
            "parent": v["parent"], "parent_column": v["parent_column"],
            "cardinality": v["cardinality"], "view": v["view"],
        }
        for v in views
    ]
    metrics = [
        {
            "table": r["table"], "dataset": r["dataset"], "grain": "day" + (f" by {r['dimension']}" if r["dimension"] else ""),
            "measures": r["measures"], "dimension": r["dimension"],
            "columns": ["day"] + ([r["dimension"]] if r["dimension"] else []) + ["row_count"]
            + [f"{fn}_{safe_name(m)}" for m in r["measures"] for fn in ("sum", "avg", "min", "max")],
            "description": f"Daily {r['dataset']}: sum, average, min and max of {', '.join(r['measures'])}"
            + (f", split by {r['dimension']}" if r["dimension"] else "") + " (precomputed; prefer for trends and totals)",
            "synonyms": sorted({"daily", "trend", "per day", "over time", *r["measures"]}),
        }
        for r in rollups
    ]

    identity = {"contracts": sorted((n, c.get("contract_hash")) for n, c in contracts.items()),
                "metrics": [m["table"] for m in metrics], "o": overrides}
    # The catalog describes the data that is served, so a new data snapshot is a new catalog version (its row
    # counts and freshness would otherwise stay as they were until a contract happened to change). Left out
    # when no snapshot is known, so catalogs built before snapshots keep their fingerprint.
    served_snapshots = sorted((n, loads[n]["snapshot_id"]) for n in contracts if loads.get(n, {}).get("snapshot_id"))
    if served_snapshots:
        identity["data"] = served_snapshots
    fingerprint = hashlib.sha256(json.dumps(identity, sort_keys=True, default=str).encode()).hexdigest()
    return {
        "catalog_version": CATALOG_VERSION,
        "tenant_id": tenant_id,
        "fingerprint": fingerprint,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "datasets": datasets,
        "relationships": relationships,
        "metrics": metrics,
    }


def allowed_tables(catalog: Dict[str, Any]) -> Set[str]:
    """Every object the agent may query: tables, rollups and join views."""
    return set(catalog["datasets"]) | {m["table"] for m in catalog["metrics"]} | {r["view"] for r in catalog["relationships"]}


def restricted_columns(catalog: Dict[str, Any]) -> Set[str]:
    """Column names that are PII anywhere in the tenant (blocked by name as a second layer)."""
    return {c["name"] for ds in catalog["datasets"].values() for c in ds["columns"] if c["restricted"]}
