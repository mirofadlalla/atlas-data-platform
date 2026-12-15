"""ClickHouse SQL generation from approved contracts (plan change 6, serving layer).

Pure functions: contract in, SQL strings out, so every statement can be reviewed and
tested without a ClickHouse server.

Tenancy (plan option A): one database per tenant, one table per dataset. The agent's
user is granted ``SELECT`` only on its own database, and only on the *non-PII columns*
of each table, so masking is enforced by the database, not by the SQL the model writes.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from typing import Any, Dict, List, Optional, Tuple

DB_PREFIX = "atlas_t_"
CATEGORY_ROLES = {"category", "status", "currency_code", "country_code"}
MEASURE_ROLES = {"amount", "quantity", "measure"}
TEMPORAL_PREFERENCE = ("created_at", "event_date", "updated_at")
PII_CLASSES = {"contact", "sensitive", "personal", "unclassified"}

AGENT_LIMITS = {
    "readonly": 1,
    "max_execution_time": 20,
    "max_rows_to_read": 200_000_000,
    "max_result_rows": 10_000,
    "result_overflow_mode": "'break'",
    "max_memory_usage": 2_000_000_000,
    "max_threads": 4,
    "max_ast_elements": 2_000,
}


# --------------------------------------------------------------------------
# names and quoting
# --------------------------------------------------------------------------

def safe_name(value: str) -> str:
    """Lower-case identifier characters only (Unicode letters kept), never empty."""
    cleaned = re.sub(r"[^\w]+", "_", value.lower(), flags=re.UNICODE).strip("_")
    return cleaned or "x"


def q(identifier: str) -> str:
    """Backtick-quote an identifier."""
    return "`" + identifier.replace("`", "``") + "`"


def lit(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


SLUG_MAX = 24      # readable part only; uniqueness comes from the hash
HASH_LEN = 12      # 48 bits of sha256 over the exact tenant id


def tenant_slug(tenant_id: str) -> str:
    """Collision-free physical name for a tenant: ``<ascii slug>_<hash of the exact id>``.

    ``safe_name`` is lossy (``acme-corp`` and ``acme_corp`` both become ``acme_corp``), which
    would put two tenants in one database under one user. The hash is taken over the raw id,
    so distinct ids always get distinct names; the slug is only there so humans can read it.
    Non-ASCII ids (Arabic names, say) give an empty slug and rely on the hash alone.
    """
    if not isinstance(tenant_id, str) or not tenant_id.strip():
        raise ValueError("tenant_id must be a non-empty string")
    digest = hashlib.sha256(tenant_id.encode("utf-8")).hexdigest()[:HASH_LEN]
    slug = re.sub(r"[^a-z0-9]+", "_", tenant_id.lower()).strip("_")[:SLUG_MAX].strip("_")
    return f"{slug}_{digest}" if slug else f"t_{digest}"


def tenant_db(tenant_id: str) -> str:
    return f"{DB_PREFIX}{tenant_slug(tenant_id)}"


def agent_user(tenant_id: str) -> str:
    return f"agent_{tenant_slug(tenant_id)}"


def agent_password(tenant_id: str, secret: str) -> str:
    """Deterministic per-tenant password from a platform secret, so nothing per tenant is stored."""
    if not secret:
        raise ValueError("ATLAS_AGENT_SECRET is required to derive tenant agent passwords")
    return hmac.new(secret.encode(), f"agent:{tenant_id}".encode(), hashlib.sha256).hexdigest()


def fq(db: str, table: str) -> str:
    return f"{q(db)}.{q(table)}"


# --------------------------------------------------------------------------
# types
# --------------------------------------------------------------------------

def ch_type(col: Dict[str, Any], nullable: bool) -> str:
    target = col["target_type"].upper()
    role = col.get("role")
    if target.startswith("DECIMAL"):
        base = "Decimal" + target[len("DECIMAL"):].replace(" ", "")
    elif target == "STRING":
        base = "String"
    else:
        base = {
            "BIGINT": "Int64", "INTEGER": "Int32", "SMALLINT": "Int16", "TINYINT": "Int8",
            "DOUBLE": "Float64", "FLOAT": "Float32", "BOOLEAN": "Bool",
            "DATE": "Date32", "TIMESTAMP": "DateTime64(3)",
        }.get(target, "String")
    if base == "String" and role in CATEGORY_ROLES:
        return f"LowCardinality(Nullable({base}))" if nullable else f"LowCardinality({base})"
    return f"Nullable({base})" if nullable else base


def is_pii(col: Dict[str, Any]) -> bool:
    return col.get("pii", "none") in PII_CLASSES


def serving_columns(contract: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Columns that reach ClickHouse: everything except columns the contract marks ``ignored``."""
    return [c for c in contract["columns"] if c["role"] != "ignored"]


def temporal_column(contract: Dict[str, Any]) -> Optional[str]:
    cols = {c["name"]: c for c in serving_columns(contract)}
    for wanted in TEMPORAL_PREFERENCE:
        for c in cols.values():
            if c["role"] == wanted and c["target_type"].upper() in {"DATE", "TIMESTAMP"} and not c.get("absent_in_source"):
                return c["name"]
    return None


def sort_key(contract: Dict[str, Any]) -> List[str]:
    """Primary key; for fact tables with a temporal column, the temporal column first."""
    pk = [c for c in contract["dataset"].get("primary_key", []) if c in {x["name"] for x in serving_columns(contract)}]
    temporal = temporal_column(contract)
    if contract["dataset"].get("table_kind") == "fact" and temporal and temporal not in pk:
        return [temporal] + pk
    return pk


# --------------------------------------------------------------------------
# tables
# --------------------------------------------------------------------------

def table_sql(db: str, table: str, contract: Dict[str, Any]) -> str:
    """CREATE TABLE for one dataset. Nullable only where the contract allows nulls."""
    pk = set(contract["dataset"].get("primary_key", []))
    keys = sort_key(contract)
    lines = []
    for col in serving_columns(contract):
        nullable = col.get("nullable", True) and col["name"] not in pk
        lines.append(f"    {q(col['name'])} {ch_type(col, nullable)}")

    mode = contract["dataset"].get("load_mode", "snapshot")
    order = contract["dataset"].get("dedup_order_column")
    if mode == "upsert":
        engine = f"ReplacingMergeTree({q(order)})" if order else "ReplacingMergeTree"
    else:
        engine = "MergeTree"
    order_by = "(" + ", ".join(q(k) for k in keys) + ")" if keys else "tuple()"
    settings = " SETTINGS allow_nullable_key = 1" if any(
        c["name"] in keys and c.get("nullable", True) and c["name"] not in pk for c in serving_columns(contract)
    ) else ""
    return (
        f"CREATE TABLE {fq(db, table)}\n(\n" + ",\n".join(lines) + f"\n)\nENGINE = {engine}\nORDER BY {order_by}{settings}"
    )


def staging_name(table: str) -> str:
    return f"{table}__stg"


# --------------------------------------------------------------------------
# generic Gold: rollups and join views
# --------------------------------------------------------------------------

def rollup_specs(
    contracts: Dict[str, Dict[str, Any]], max_dimensions: int = 3, max_measures: int = 6, max_objects: int = 40
) -> List[Dict[str, Any]]:
    """Daily rollups for datasets with a temporal column and at least one measure, capped per tenant."""
    specs: List[Dict[str, Any]] = []
    for dataset in sorted(contracts):
        contract = contracts[dataset]
        cols = serving_columns(contract)
        temporal = temporal_column(contract)
        measures = [c["name"] for c in cols if c["role"] in MEASURE_ROLES and not c.get("absent_in_source")][:max_measures]
        if not temporal or not measures:
            continue
        dims = [c["name"] for c in sorted(
            (c for c in cols if c["role"] in CATEGORY_ROLES and not is_pii(c) and not c.get("absent_in_source")),
            key=lambda c: -c.get("confidence", 0),
        )][:max_dimensions]
        base = {"dataset": dataset, "temporal": temporal, "measures": measures}
        specs.append({**base, "table": f"r_{safe_name(dataset)}_daily", "dimension": None})
        for dim in dims:
            specs.append({**base, "table": f"r_{safe_name(dataset)}_daily_by_{safe_name(dim)}", "dimension": dim})
    return specs[:max_objects]


def rollup_sql(db: str, spec: Dict[str, Any]) -> str:
    """Atomic rebuild of one rollup (CREATE OR REPLACE ... AS SELECT)."""
    day = f"assumeNotNull(toDate({q(spec['temporal'])}))"  # rows with a NULL date are filtered out below
    dim = spec["dimension"]
    select = [f"{day} AS day"] + ([q(dim)] if dim else []) + ["count() AS row_count"]
    for m in spec["measures"]:
        sm = safe_name(m)
        select += [f"sum({q(m)}) AS sum_{sm}", f"avg({q(m)}) AS avg_{sm}", f"min({q(m)}) AS min_{sm}", f"max({q(m)}) AS max_{sm}"]
    group = "day" + (f", {q(dim)}" if dim else "")
    return (
        f"CREATE OR REPLACE TABLE {fq(db, spec['table'])}\nENGINE = MergeTree\nORDER BY ({group})\n"
        f"SETTINGS allow_nullable_key = 1  -- category columns can be NULL\nAS SELECT\n    "
        + ",\n    ".join(select)
        + f"\nFROM {fq(db, spec['dataset'])}\nWHERE {q(spec['temporal'])} IS NOT NULL\nGROUP BY {group}"
    )


def join_view_specs(contracts: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """One view per approved or inferred relationship whose two datasets are both served."""
    specs: List[Dict[str, Any]] = []
    for child, contract in sorted(contracts.items()):
        for rel in contract.get("relationships", []):
            parent = rel["parent_dataset"]
            if parent not in contracts or parent == child:
                continue
            specs.append({
                "view": f"j_{safe_name(child)}__{safe_name(parent)}",
                "child": child, "parent": parent,
                "child_column": rel["child_column"], "parent_column": rel["parent_column"],
                "cardinality": rel.get("cardinality", "many_to_one"),
            })
    return specs


def join_view_sql(db: str, spec: Dict[str, Any], contracts: Dict[str, Dict[str, Any]], definer: str) -> str:
    """Join view without PII columns. Runs as the definer so the agent needs no grant on the base tables' PII."""
    child_cols = [c for c in serving_columns(contracts[spec["child"]]) if not is_pii(c)]
    parent_cols = [
        c for c in serving_columns(contracts[spec["parent"]])
        if not is_pii(c) and c["name"] != spec["parent_column"]
    ]
    select = [f"c.{q(c['name'])} AS {q(c['name'])}" for c in child_cols]
    select += [f"p.{q(c['name'])} AS {q(safe_name(spec['parent']) + '__' + c['name'])}" for c in parent_cols]
    return (
        f"CREATE OR REPLACE VIEW {fq(db, spec['view'])}\nDEFINER = {q(definer)} SQL SECURITY DEFINER\nAS SELECT\n    "
        + ",\n    ".join(select)
        + f"\nFROM {fq(db, spec['child'])} AS c\nLEFT JOIN {fq(db, spec['parent'])} AS p"
        f" ON c.{q(spec['child_column'])} = p.{q(spec['parent_column'])}"
    )


# --------------------------------------------------------------------------
# access (database-enforced tenancy and masking)
# --------------------------------------------------------------------------

def access_statements(
    tenant_id: str,
    password: str,
    contracts: Dict[str, Dict[str, Any]],
    rollups: List[Dict[str, Any]],
    views: List[Dict[str, Any]],
    include_pii_user: bool = False,
) -> List[str]:
    """Create the tenant's agent user and grant it exactly what it may read.

    The user is read-only, resource-limited, and can ``SELECT`` only non-PII columns of its
    own tables plus its rollups and join views. Re-running revokes and re-grants, so removed
    or newly PII-tagged columns lose access.
    """
    db, user = tenant_db(tenant_id), agent_user(tenant_id)
    settings = ", ".join(f"{k} = {v}" for k, v in AGENT_LIMITS.items())
    stmts = [
        f"CREATE USER IF NOT EXISTS {q(user)} IDENTIFIED WITH sha256_password BY {lit(password)} "
        f"DEFAULT DATABASE {q(db)} SETTINGS {settings}",
        f"ALTER USER {q(user)} IDENTIFIED WITH sha256_password BY {lit(password)} DEFAULT DATABASE {q(db)} SETTINGS {settings}",
        f"REVOKE ALL ON {q(db)}.* FROM {q(user)}",
    ]
    for dataset in sorted(contracts):
        allowed = [c["name"] for c in serving_columns(contracts[dataset]) if not is_pii(c)]
        if allowed:
            stmts.append(f"GRANT SELECT({', '.join(q(c) for c in allowed)}) ON {fq(db, dataset)} TO {q(user)}")
    for spec in rollups:
        stmts.append(f"GRANT SELECT ON {fq(db, spec['table'])} TO {q(user)}")
    for spec in views:
        stmts.append(f"GRANT SELECT ON {fq(db, spec['view'])} TO {q(user)}")
    stmts.append(
        f"CREATE QUOTA IF NOT EXISTS {q('q_' + user)} KEYED BY user_name "
        f"FOR INTERVAL 1 hour MAX queries = 600, read_rows = 5000000000 TO {q(user)}"
    )
    if include_pii_user:
        pii_user = f"{user}_pii"
        stmts += [
            f"CREATE USER IF NOT EXISTS {q(pii_user)} IDENTIFIED WITH sha256_password BY {lit(password + ':pii')} "
            f"DEFAULT DATABASE {q(db)} SETTINGS {settings}",
            f"GRANT SELECT ON {q(db)}.* TO {q(pii_user)}",
        ]
    return stmts
