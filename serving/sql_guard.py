"""Static validation of agent SQL before it reaches ClickHouse (plan: safety layer "Static check").

Accepts exactly one read-only SELECT over objects listed in the tenant catalog, with no
file/URL/remote table functions, no SETTINGS/FORMAT/INTO clauses, no restricted (PII)
columns, and a LIMIT (added when missing, clamped when too large).

This is one layer of several. The database enforces the real boundary (a per-tenant user
with column-level grants, read-only, resource limits); the guard gives early, readable
errors and removes whole classes of attempts before they are sent.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Set

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

MAX_SQL_CHARS = 20_000
MAX_AST_NODES = 2_000

FORBIDDEN_FUNCTIONS = {
    "file", "url", "urlcluster", "s3", "s3cluster", "gcs", "remote", "remotesecure", "mysql", "postgresql",
    "mongodb", "redis", "sqlite", "jdbc", "odbc", "hdfs", "hdfscluster", "azureblobstorage", "deltalake",
    "iceberg", "hudi", "cluster", "clusterallreplicas", "executable", "input", "format", "view", "merge",
    "getsetting", "getmacro", "hostname", "currentuser", "currentdatabase", "version", "uptime",
    "system", "fuzzquery", "generaterandom", "loop",
}
FORBIDDEN_FUNCTION_PREFIXES = ("dict", "sleep", "file", "url", "s3")

FORBIDDEN_NODES = tuple(
    getattr(exp, name) for name in (
        "Insert", "Update", "Delete", "Drop", "Create", "Alter", "AlterTable", "Command", "Set", "Use", "Merge",
        "TruncateTable", "Into", "Copy", "Show", "Describe", "Transaction", "Commit", "Rollback", "Grant",
        "Attach", "Detach", "Pragma", "Analyze", "LoadData", "Kill", "Refresh", "Revoke",
    ) if hasattr(exp, name)
)
FORBIDDEN_CLAUSES = {"settings", "format", "into", "outfile", "infile"}


@dataclass
class GuardResult:
    ok: bool
    sql: Optional[str] = None
    errors: List[str] = field(default_factory=list)
    tables: Set[str] = field(default_factory=set)


def _function_name(node: exp.Expression) -> str:
    if isinstance(node, exp.Anonymous):
        return str(node.name).lower()
    try:
        return str(node.sql_name()).lower()
    except Exception:  # noqa: BLE001
        return node.key.lower()


def validate_sql(
    sql: str,
    allowed_tables: Iterable[str],
    restricted_by_table: Optional[Dict[str, Set[str]]] = None,
    tenant_database: Optional[str] = None,
    default_limit: int = 1000,
    max_limit: int = 10_000,
) -> GuardResult:
    allowed = set(allowed_tables)
    restricted_by_table = restricted_by_table or {}
    errors: List[str] = []

    text = (sql or "").strip()
    if not text:
        return GuardResult(False, errors=["empty SQL"])
    if len(text) > MAX_SQL_CHARS:
        return GuardResult(False, errors=[f"SQL is longer than {MAX_SQL_CHARS} characters"])

    try:
        statements = [s for s in sqlglot.parse(text, read="clickhouse") if s is not None]
    except SqlglotError as exc:
        return GuardResult(False, errors=[f"cannot parse SQL: {str(exc).splitlines()[0][:200]}"])
    if len(statements) != 1:
        return GuardResult(False, errors=["exactly one statement is allowed"])
    stmt = statements[0]

    if not isinstance(stmt, exp.Query):
        return GuardResult(False, errors=["only SELECT queries are allowed"])

    nodes = list(stmt.walk())
    if len(nodes) > MAX_AST_NODES:
        return GuardResult(False, errors=["query is too complex"])

    for node in nodes:
        if isinstance(node, FORBIDDEN_NODES):
            errors.append(f"{type(node).__name__} statements are not allowed")
        if isinstance(node, (exp.Select, exp.Union)):
            for clause in FORBIDDEN_CLAUSES:
                if node.args.get(clause):
                    errors.append(f"{clause.upper()} clause is not allowed")
        if type(node).__name__ in {"Settings", "Format", "OutputFormat", "Into"}:
            errors.append(f"{type(node).__name__.upper()} clause is not allowed")
        if isinstance(node, (exp.Func, exp.Anonymous)):
            name = _function_name(node)
            if name in FORBIDDEN_FUNCTIONS or name.startswith(FORBIDDEN_FUNCTION_PREFIXES):
                errors.append(f"function '{name}' is not allowed")
    if errors:
        return GuardResult(False, errors=sorted(set(errors)))

    cte_names = {c.alias for c in stmt.find_all(exp.CTE)}
    referenced: Set[str] = set()
    for table in stmt.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier):
            errors.append("table functions are not allowed")
            continue
        if table.catalog:
            errors.append("catalog-qualified tables are not allowed")
        if table.db and table.db != tenant_database:
            errors.append(f"database '{table.db}' is not accessible")
            continue
        name = table.name
        if not table.db and name in cte_names:
            continue
        if name not in allowed:
            errors.append(f"table '{name}' is not in the catalog")
        else:
            referenced.add(name)
    if errors:
        return GuardResult(False, errors=sorted(set(errors)), tables=referenced)

    restricted: Set[str] = set()
    for t in referenced:
        restricted |= set(restricted_by_table.get(t, ()))
    for star in stmt.find_all(exp.Star):
        if restricted:
            errors.append("SELECT * is not allowed here because some columns are restricted; list columns explicitly")
            break
    for col in stmt.find_all(exp.Column):
        if col.name in restricted:
            errors.append(f"column '{col.name}' is restricted")
    if errors:
        return GuardResult(False, errors=sorted(set(errors)), tables=referenced)

    stmt = _apply_limit(stmt, default_limit, max_limit)
    return GuardResult(True, sql=stmt.sql(dialect="clickhouse"), tables=referenced)


def _apply_limit(stmt: exp.Query, default_limit: int, max_limit: int) -> exp.Query:
    limit = stmt.args.get("limit")
    if limit is None:
        return stmt.limit(default_limit)
    expression = limit.expression if isinstance(limit, exp.Limit) else None
    if isinstance(expression, exp.Literal) and expression.is_int:
        if int(expression.name) > max_limit:
            return stmt.limit(max_limit)
        return stmt
    return stmt.limit(max_limit)  # non-literal limit: clamp
