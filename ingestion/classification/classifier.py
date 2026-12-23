"""Column-role classification and relationship inference (plan change 3).

Input: the per-dataset profiles from the profiler plus the Bronze Parquet files.
Output (JSON-serialisable): for each dataset, a role per column with confidence
and the evidence behind it, a primary key (single or composite), and for the
tenant, inferred foreign-key relationships and a fact / dimension label per table.

Everything is evidence-scored, never a bare guess: each role carries the reasons
that produced it, an alternative when one is close, and ``needs_review`` when
the call is weak. Relationships are only reported when value containment is
measured on the real data, so a name match alone never creates a join.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Tuple

import duckdb

CLASSIFIER_VERSION = 1

NUMERIC_TYPES = {"BIGINT", "DECIMAL", "INTEGER", "DOUBLE", "FLOAT", "HUGEINT", "SMALLINT", "TINYINT"}

NAME_HINTS = {
    "amount": ("amount", "price", "total", "cost", "revenue", "fee", "tax", "discount", "balance", "salary", "subtotal", "paid", "value"),
    "quantity": ("quantity", "qty", "count", "units", "stock", "num_", "number_of"),
    "ratio": ("percent", "pct", "rate", "ratio", "share"),
    "identifier": ("id", "code", "sku", "number", "no", "ref", "key", "uuid"),
    "status": ("status", "state", "stage", "phase"),
    "name": ("name", "title", "label"),
    "free_text": ("description", "notes", "note", "comment", "remarks", "text", "message", "reason"),
    "location_text": ("address", "street", "city", "region", "governorate", "district"),
    "birth_date": ("birth", "dob"),
    "created_at": ("created", "placed", "ordered", "order_date", "signup", "registered", "opened"),
    "updated_at": ("updated", "modified", "changed", "last_seen", "synced"),
}


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------

def _tokens(name: str) -> List[str]:
    return [t for t in re.split(r"[^\w]+|_", name.lower()) if t]


def _has_hint(name: str, role: str) -> Optional[str]:
    lowered = name.lower()
    tokens = set(_tokens(name))
    for hint in NAME_HINTS[role]:
        if hint.endswith("_"):
            if lowered.startswith(hint) or hint in lowered:
                return hint
        elif hint in tokens or (len(hint) > 3 and hint in lowered):
            return hint
    return None


def singular(word: str) -> str:
    word = word.lower()
    if word.endswith("ies") and len(word) > 3:
        return word[:-3] + "y"
    if word.endswith("ses") or word.endswith("xes"):
        return word[:-2]
    if word.endswith("s") and not word.endswith("ss") and len(word) > 2:
        return word[:-1]
    return word


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class _Scores:
    """Accumulates role scores with the reasons behind them."""

    def __init__(self) -> None:
        self.scores: Dict[str, float] = {}
        self.why: Dict[str, List[str]] = {}

    def add(self, role: str, score: float, reason: str) -> None:
        self.scores[role] = min(0.99, self.scores.get(role, 0.0) + score)
        self.why.setdefault(role, []).append(reason)

    def best(self) -> Tuple[str, float, List[str], Optional[Dict[str, Any]]]:
        if not self.scores:
            return "unknown", 0.0, ["no signal"], None
        ranked = sorted(self.scores.items(), key=lambda kv: kv[1], reverse=True)
        role, score = ranked[0]
        alt = None
        if len(ranked) > 1 and ranked[1][1] >= score - 0.2:
            alt = {"role": ranked[1][0], "confidence": round(ranked[1][1], 2)}
        return role, score, self.why[role], alt


# --------------------------------------------------------------------------
# column roles
# --------------------------------------------------------------------------

def classify_column(col: Dict[str, Any], row_count: int, dataset: str) -> Dict[str, Any]:
    name = col["name"]
    itype = (col.get("inferred_type") or "VARCHAR").upper()
    flags = set(col.get("flags", []))
    patterns = col.get("patterns", {})
    distinct = col.get("distinct_count") or 0
    null_rate = col.get("null_rate")
    nn = row_count - (col.get("null_count") or 0)
    avg_len = (col.get("length") or {}).get("avg") or 0
    unique_ratio = col.get("unique_ratio") or 0
    s = _Scores()

    if itype == "EMPTY" or "empty" in flags or "empty_dataset" in flags:
        s.add("ignored", 0.95, "column has no values")
    elif "constant" in flags:
        s.add("ignored", 0.8, "single constant value")

    if nn:
        # typed / pattern evidence
        if itype == "BOOLEAN" or "possible_boolean" in flags:
            s.add("flag", 0.8, "two-value yes/no style column" if itype == "BOOLEAN" else "only 0 and 1 present")
        elif distinct == 2 and itype == "VARCHAR":
            s.add("flag", 0.35, "exactly two distinct values")
        for pat, role in (("email", "email"), ("phone", "phone"), ("url", "url")):
            share = patterns.get(pat, 0)
            if share >= 0.8:
                s.add(role, 0.9, f"{share:.0%} of values look like {pat}")
        if patterns.get("uuid", 0) >= 0.8:
            s.add("identifier", 0.8, "values are UUIDs")
        if patterns.get("currency_code", 0) >= 0.8:
            s.add("currency_code", 0.85, f"{patterns['currency_code']:.0%} of values are ISO currency codes")
        if patterns.get("country_code", 0) >= 0.8:
            s.add("country_code", 0.8, f"{patterns['country_code']:.0%} of values are country codes")

        # dates
        if itype in {"DATE", "TIMESTAMP"} or itype.startswith("TIMESTAMP"):
            if _has_hint(name, "birth_date"):
                s.add("birth_date", 0.85, "date with birth/dob in the name")
            elif _has_hint(name, "updated_at"):
                s.add("updated_at", 0.8, f"timestamp named like '{_has_hint(name, 'updated_at')}'")
            elif _has_hint(name, "created_at"):
                s.add("created_at", 0.75, f"date named like '{_has_hint(name, 'created_at')}'")
            else:
                s.add("event_date", 0.6, f"{itype.lower()} column")
            s.add("event_date", 0.1, "temporal values")

        # identifiers
        id_hint = _has_hint(name, "identifier")
        if itype in {"VARCHAR", "BIGINT"} or itype == "INTEGER":
            if id_hint and itype != "DECIMAL":
                s.add("identifier", 0.55, f"name contains '{id_hint}'")
            if "leading_zeros" in flags:
                s.add("identifier", 0.35, "leading zeros: code-like value kept as text")
            if "unique_key_candidate" in flags:
                s.add("identifier", 0.3, "every value unique and non-null")
            elif unique_ratio >= 0.98 and nn >= 20 and itype == "VARCHAR" and avg_len <= 40:
                s.add("identifier", 0.25, f"{unique_ratio:.0%} of values unique")

        # numeric measures
        if itype in NUMERIC_TYPES or itype.startswith("DECIMAL"):
            amount_hint = _has_hint(name, "amount")
            qty_hint = _has_hint(name, "quantity")
            ratio_hint = _has_hint(name, "ratio")
            if amount_hint:
                s.add("amount", 0.65, f"numeric named like '{amount_hint}'")
            if qty_hint:
                s.add("quantity", 0.65, f"numeric named like '{qty_hint}'")
            if ratio_hint:
                s.add("ratio", 0.5, f"numeric named like '{ratio_hint}'")
            numeric = col.get("numeric") or {}
            if itype == "DECIMAL" and (col.get("scale") or 0) >= 2:
                s.add("amount", 0.2, "decimal with 2+ fractional digits")
            if numeric and 0 <= numeric.get("min", -1) and numeric.get("max", 2) <= 1.0 and itype == "DECIMAL":
                s.add("ratio", 0.3, "values between 0 and 1")
            if distinct <= 20 and nn >= 50 and not id_hint:
                s.add("category_code", 0.5, f"only {distinct} distinct numeric values")
            elif not (amount_hint or qty_hint or ratio_hint) and not id_hint:
                s.add("measure", 0.45, "numeric with many distinct values")
            if itype == "BIGINT" and qty_hint is None and amount_hint is None and (col.get("numeric") or {}).get("min", 0) >= 0 and distinct > 20:
                s.add("measure", 0.05, "non-negative whole numbers")

        # text-like
        if itype == "VARCHAR":
            if _has_hint(name, "status"):
                s.add("status", 0.6, f"name contains '{_has_hint(name, 'status')}'")
                if distinct <= 30:
                    s.add("status", 0.25, f"{distinct} distinct values")
            low_card = distinct <= 100 and nn and distinct / nn <= 0.2
            if low_card and not patterns:
                s.add("category", 0.5, f"{distinct} distinct values across {nn} rows")
            if _has_hint(name, "name") and avg_len <= 60:
                s.add("name", 0.6, f"name contains '{_has_hint(name, 'name')}'")
            if _has_hint(name, "location_text"):
                s.add("location_text", 0.5, f"name contains '{_has_hint(name, 'location_text')}'")
            if _has_hint(name, "free_text") or avg_len > 60:
                s.add("free_text", 0.55 if avg_len > 60 else 0.4,
                      "long text values" if avg_len > 60 else f"name contains '{_has_hint(name, 'free_text')}'")
            if not s.scores:
                s.add("text", 0.3, "plain text, no stronger signal")
        elif not s.scores:
            s.add("unknown", 0.1, "no signal")

        if null_rate is not None and null_rate >= 0.95:
            s.add("ignored", 0.2, f"{null_rate:.0%} null")

    role, score, why, alt = s.best()
    result = {
        "role": role,
        "confidence": round(score, 2),
        "evidence": why,
        "needs_review": score < 0.6 or (alt is not None and alt["confidence"] >= score - 0.1),
    }
    if alt:
        result["alternative"] = alt
    if "pii_hint" in flags:
        result["pii"] = True
    return result


# --------------------------------------------------------------------------
# primary keys
# --------------------------------------------------------------------------

def _pk_name_score(column: str, dataset: str) -> int:
    lowered = column.lower()
    one = singular(dataset)
    if lowered == "id":
        return 3
    if lowered in {f"{one}_id", f"{dataset.lower()}_id", f"{one}_code", f"{one}_number", f"{one}_no", f"{one}_key", f"{one}_sku"}:
        return 4
    if lowered.endswith("_id") or lowered.endswith("_code"):
        return 1
    return 0


def find_primary_key(
    dataset: str, path: Path, profile: Dict[str, Any], roles: Dict[str, Dict[str, Any]]
) -> Dict[str, Any]:
    columns = {c["name"]: c for c in profile["columns"]}
    singles = [
        c["name"] for c in profile["columns"]
        if "unique_key_candidate" in c.get("flags", [])
        and roles[c["name"]]["role"] in {"identifier", "measure", "category_code", "unknown", "text", "event_date", "created_at"}
        and roles[c["name"]]["role"] not in {"measure", "event_date", "created_at"}
    ]
    if singles:
        ranked = sorted(singles, key=lambda n: (-_pk_name_score(n, dataset), columns[n]["position"]))
        best = ranked[0]
        why = [f"unique and non-null on all {profile['row_count']} rows"]
        if _pk_name_score(best, dataset):
            why.append("name matches the table")
        return {"columns": [best], "kind": "single", "confidence": 0.95 if _pk_name_score(best, dataset) else 0.75,
                "evidence": why, "alternatives": ranked[1:3]}

    # composite: identifier-like columns only, up to three together
    candidates = [n for n, r in roles.items() if r["role"] in {"identifier", "category_code", "category", "event_date"} and (columns[n].get("null_rate") or 0) == 0][:6]
    rows = profile["row_count"]
    if rows == 0 or len(candidates) < 2:
        return {"columns": [], "kind": "none", "confidence": 0.0, "evidence": ["no unique column or combination found"]}
    src = f"read_parquet({_lit(str(path))}, hive_partitioning = false)"
    with duckdb.connect() as con:
        for size in (2, 3):
            for combo in combinations(candidates, size):
                cols = ", ".join(_q(c) for c in combo)
                distinct = con.execute(f"SELECT count(*) FROM (SELECT DISTINCT {cols} FROM {src})").fetchone()[0]
                if distinct == rows:
                    return {"columns": list(combo), "kind": "composite", "confidence": 0.7,
                            "evidence": [f"combination is unique on all {rows} rows"]}
    return {"columns": [], "kind": "none", "confidence": 0.0, "evidence": ["no unique column or combination found"]}


# --------------------------------------------------------------------------
# relationships
# --------------------------------------------------------------------------

def _name_score(child_col: str, parent_dataset: str, parent_col: str) -> Tuple[float, str]:
    c, p = child_col.lower(), parent_col.lower()
    one = singular(parent_dataset)
    if c == p and p not in {"id"}:
        return 1.0, f"same column name '{child_col}'"
    if c in {f"{one}_{p}", f"{parent_dataset.lower()}_{p}", f"{one}{p}"}:
        return 1.0, f"'{child_col}' follows '{one}' + '{parent_col}'"
    if c.endswith(p) and p not in {"id"} and len(p) >= 3:
        return 0.7, f"'{child_col}' ends with '{parent_col}'"
    if set(_tokens(c)) & set(_tokens(p)) - {"id", "code", "no", "number"}:
        return 0.4, "shared name tokens"
    return 0.0, ""

# check how many distinct values of the child column exist in the parent column
def _containment(con, child: Path, child_col: str, parent: Path, parent_col: str) -> Tuple[int, int]:
    def distinct_values(path: Path, col: str) -> str:
        return (
            f"SELECT DISTINCT TRIM(CAST({_q(col)} AS VARCHAR)) AS v FROM "
            f"read_parquet({_lit(str(path))}, hive_partitioning = false) "
            f"WHERE {_q(col)} IS NOT NULL AND TRIM(CAST({_q(col)} AS VARCHAR)) <> ''"
        )
    row = con.execute(
        f"WITH c AS ({distinct_values(child, child_col)}), p AS ({distinct_values(parent, parent_col)}) "
        f"SELECT (SELECT count(*) FROM c), (SELECT count(*) FROM c JOIN p USING (v))"
    ).fetchone()
    return int(row[0]), int(row[1])


def infer_relationships(datasets: Dict[str, "DatasetInput"], results: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    '''
    Infer foreign-key relationships between datasets, returning a list of dicts with
    child_dataset, child_column, parent_dataset, parent_column, containment,
    orphan_values, cardinality, confidence, and evidence.
    '''
    found: List[Dict[str, Any]] = []
    with duckdb.connect() as con:
        for parent_name, parent in datasets.items():
            pk = results[parent_name]["primary_key"]
            if pk["kind"] != "single":
                continue  # composite parents are not joined automatically yet
            pcol = pk["columns"][0]
            ptype = _col(parent.profile, pcol).get("inferred_type")

            for child_name, child in datasets.items():
                if child_name == parent_name:
                    continue
                for ccol in child.profile["columns"]:
                    cname = ccol["name"]
                    crole = results[child_name]["columns"][cname]["role"]
                    if crole not in {"identifier", "category_code", "unknown", "text", "category"}:
                        continue
                    ctype = ccol.get("inferred_type")
                    if ctype != ptype and not ({ctype, ptype} <= {"VARCHAR", "BIGINT", "INTEGER"}):
                        continue
                    nscore, nwhy = _name_score(cname, parent_name, pcol)
                    high_card_text = ptype == "VARCHAR" and (ccol.get("distinct_count") or 0) >= 50
                    if nscore == 0 and not high_card_text:
                        continue  # whole-number ids always overlap by accident; need a name or a rich value space

                    total, matched = _containment(con, child.path, cname, parent.path, pcol)
                    if total == 0:
                        continue
                    containment = matched / total
                    if containment < 0.9:
                        continue
                    child_unique = (ccol.get("unique_ratio") or 0) >= 0.999 and (ccol.get("null_rate") or 0) == 0
                    confidence = round(min(0.99, 0.5 * containment + 0.4 * nscore + 0.1 * (1 if ctype == ptype else 0.5)), 2)
                    if confidence < 0.6:
                        continue
                    evidence = [f"{containment:.1%} of distinct child values exist in {parent_name}.{pcol}"]
                    if nwhy:
                        evidence.append(nwhy)
                    found.append({
                        "child_dataset": child_name, "child_column": cname,
                        "parent_dataset": parent_name, "parent_column": pcol,
                        "containment": round(containment, 4),
                        "orphan_values": total - matched,
                        "cardinality": "one_to_one" if child_unique else "many_to_one",
                        "confidence": confidence, "evidence": evidence,
                    })

    # keep only the best parent per child column
    best: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for rel in sorted(found, key=lambda r: -r["confidence"]):
        best.setdefault((rel["child_dataset"], rel["child_column"]), rel)
    return sorted(best.values(), key=lambda r: (r["child_dataset"], r["child_column"]))


def _col(profile: Dict[str, Any], name: str) -> Dict[str, Any]:
    return next(c for c in profile["columns"] if c["name"] == name)


# --------------------------------------------------------------------------
# public API
# --------------------------------------------------------------------------

@dataclass
class DatasetInput:
    path: Path
    profile: Dict[str, Any]


def classify_tenant(tenant_id: str, datasets: Dict[str, DatasetInput]) -> Dict[str, Any]:
    """Classify every dataset of one tenant and infer relationships between them."""
    results: Dict[str, Dict[str, Any]] = {}
    for name, item in datasets.items():
        profile = item.profile
        roles = {c["name"]: classify_column(c, profile["row_count"], name) for c in profile["columns"]}
        pk = find_primary_key(name, item.path, profile, roles)
        for col in pk["columns"]:
            roles[col]["is_primary_key"] = True
        results[name] = {"row_count": profile["row_count"], "columns": roles, "primary_key": pk}

    relationships = infer_relationships(datasets, results)
    child_cols: Dict[str, List[str]] = {}
    parents: Dict[str, int] = {}
    for rel in relationships:
        child_cols.setdefault(rel["child_dataset"], []).append(rel["child_column"])
        parents[rel["parent_dataset"]] = parents.get(rel["parent_dataset"], 0) + 1
        results[rel["child_dataset"]]["columns"][rel["child_column"]]["foreign_key_to"] = (
            f"{rel['parent_dataset']}.{rel['parent_column']}"
        )

    for name, res in results.items():
        roles = [r["role"] for r in res["columns"].values()]
        has_time = any(r in {"created_at", "event_date", "updated_at"} for r in roles)
        has_measure = any(r in {"amount", "quantity", "measure"} for r in roles)
        fks = len(child_cols.get(name, []))
        referenced = parents.get(name, 0)
        if has_measure and fks >= 1 and (has_time or fks >= 2):
            kind, why = "fact", [f"{fks} foreign key(s) plus numeric measures" + (" and a date" if has_time else "")]
        elif referenced and not has_measure:
            kind, why = "dimension", [f"referenced by {referenced} other relationship(s), no measures"]
        elif res["primary_key"]["kind"] != "none" and not has_measure:
            kind, why = "dimension", ["has a key and no measures"]
        else:
            kind, why = "unknown", ["not enough signals"]
        res["table_kind"] = {"kind": kind, "evidence": why}

    return {
        "classifier_version": CLASSIFIER_VERSION,
        "classified_at": datetime.now(timezone.utc).isoformat(),
        "tenant_id": tenant_id,
        "datasets": results,
        "relationships": relationships,
        "review_queue": [
            {"dataset": d, "column": c, "role": r["role"], "confidence": r["confidence"]}
            for d, res in results.items() for c, r in res["columns"].items() if r.get("needs_review")
        ],
    }
