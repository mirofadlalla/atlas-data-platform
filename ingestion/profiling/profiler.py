"""Column profiler for Bronze Parquet files (plan change 2).

Reads a landed file once with DuckDB and produces a JSON-serialisable profile:

* per column: null rate (blank counts as null), distinct count, length range,
  numeric / temporal ranges, pattern shares (email, phone, national id, IBAN, IP,
  URL, UUID, currency code, country code), flags, and top values *only* for
  columns that pass the default-deny privacy policy (see ``privacy.py``);
* the *inferred* type, decided from the values (narrowest type that parses at
  least ``parse_threshold`` of non-null values), with day-first vs month-first
  dates resolved from the data and leading-zero identifiers kept as text;
* single-column key candidates.

The profiler only observes. It never changes data and does not assign roles;
that is the classifier's job (change 3).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import duckdb

from ingestion.profiling.privacy import check_values, name_pii_hint, precheck_value_retention

PROFILE_VERSION = 2   # 2: raw values are default-deny (no samples; top values only for safe categorical columns)
LINEAGE_COLUMNS = ("tenant_id", "dataset", "source_file", "ingested_at")

CURRENCY_CODES = (
    "USD EUR GBP EGP SAR AED KWD QAR BHD OMR JOD LBP IQD MAD TND DZD LYD SDG TRY "
    "JPY CNY INR PKR CAD AUD CHF SEK NOK DKK RUB BRL MXN ZAR KRW SGD HKD NZD"
).split()
COUNTRY_CODES = (
    "EG SA AE KW QA BH OM JO LB IQ MA TN DZ LY SD TR US GB DE FR IT ES NL BE CH SE NO DK "
    "RU CN JP IN PK CA AU BR MX ZA KR SG NZ IE PT GR PL"
).split()

# Regexes (RE2). All are written without single quotes so they can sit in SQL literals.
RE_INT = r"^[+-]?\d+$"
RE_LEAD0 = r"^[+-]?0\d+$"
RE_DEC = r"^[+-]?(\d+\.\d+|\.\d+|\d+)([eE][+-]?\d+)?$"
RE_COMMA_DEC = r"^[+-]?(\d{1,3}(\.\d{3})+|\d+),\d+$"
RE_ISO_DATE = r"^\d{4}-\d{2}-\d{2}$"
RE_TS = r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}(:?\d{2})?)?$"
RE_SLASH_DATE = r"^\d{1,2}[/.-]\d{1,2}[/.-]\d{4}$"
RE_EMAIL = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
RE_URL = r"^https?://\S+$"
RE_UUID = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
RE_PHONE = r"^\+?[\d\s\-()]{8,18}$"
RE_NATIONAL_ID_EG = r"^[23]\d{2}(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])\d{7}$"
RE_IBAN = r"^[A-Z]{2}\d{2}[A-Z0-9]{11,30}$"
RE_IPV4 = r"^(\d{1,3}\.){3}\d{1,3}$"
LONG_NUMERIC_ID_DIGITS = 12
PII_PATTERNS = {"email", "phone", "national_id", "iban", "ip_address"}


@dataclass(frozen=True)
class ProfileConfig:
    parse_threshold: float = 0.99      # share of non-null values a type must parse
    exact_distinct_rows: int = 2_000_000  # above this, distinct counts are approximate
    top_k: int = 10
    top_values_max_distinct: int = 100  # only list top values for low-cardinality columns
    top_values_max_ratio: float = 0.2
    sample_count: int = 5
    max_value_chars: int = 100
    chunk_columns: int = 40
    mostly_null_rate: float = 0.95
    pattern_min_share: float = 0.2     # report a pattern only above this share


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _in_list(values) -> str:
    return ", ".join(_lit(v) for v in values)


def _rx(col: str, pattern: str) -> str:
    return f"regexp_matches({col}, {_lit(pattern)})"


# --------------------------------------------------------------------------
# Pass 1: one aggregate row per chunk of columns
# --------------------------------------------------------------------------

def _aggregates(i: int, exact: bool) -> str:
    v = f"v{i}"
    distinct = f"count(DISTINCT {v})" if exact else f"approx_count_distinct({v})"
    lower = f"lower({v})"
    first_gt12 = (
        f"count(*) FILTER (WHERE {_rx(v, RE_SLASH_DATE)} AND "
        f"TRY_CAST(regexp_extract({v}, '^(\\d{{1,2}})', 1) AS INTEGER) > 12)"
    )
    second_gt12 = (
        f"count(*) FILTER (WHERE {_rx(v, RE_SLASH_DATE)} AND "
        f"TRY_CAST(regexp_extract({v}, '^\\d{{1,2}}[/.-](\\d{{1,2}})', 1) AS INTEGER) > 12)"
    )
    parts = {
        "nn": f"count({v})",
        "dist": distinct,
        "len_min": f"min(length({v}))",
        "len_max": f"max(length({v}))",
        "len_avg": f"avg(length({v}))",
        "int_n": f"count(*) FILTER (WHERE {_rx(v, RE_INT)})",
        "lead0_n": f"count(*) FILTER (WHERE {_rx(v, RE_LEAD0)})",
        "dec_n": f"count(*) FILTER (WHERE {_rx(v, RE_DEC)})",
        "comma_n": f"count(*) FILTER (WHERE {_rx(v, RE_COMMA_DEC)})",
        "bool_n": f"count(*) FILTER (WHERE {lower} IN ('true','false','yes','no','y','n','t','f'))",
        "iso_n": f"count(*) FILTER (WHERE {_rx(v, RE_ISO_DATE)})",
        "ts_n": f"count(*) FILTER (WHERE {_rx(v, RE_TS)})",
        "slash_n": f"count(*) FILTER (WHERE {_rx(v, RE_SLASH_DATE)})",
        "first_gt12": first_gt12,
        "second_gt12": second_gt12,
        "email_n": f"count(*) FILTER (WHERE {_rx(v, RE_EMAIL)})",
        "url_n": f"count(*) FILTER (WHERE {_rx(v, RE_URL)})",
        "natid_n": f"count(*) FILTER (WHERE {_rx(v, RE_NATIONAL_ID_EG)})",
        "iban_n": f"count(*) FILTER (WHERE {_rx(v, RE_IBAN)})",
        "ipv4_n": f"count(*) FILTER (WHERE {_rx(v, RE_IPV4)})",
        "uuid_n": f"count(*) FILTER (WHERE {_rx(v, RE_UUID)})",
        "phone_n": (
            f"count(*) FILTER (WHERE {_rx(v, RE_PHONE)} AND "
            f"length(regexp_replace({v}, '\\D', '', 'g')) >= 8 AND NOT {_rx(v, RE_ISO_DATE)})"
        ),
        "currency_n": f"count(*) FILTER (WHERE {v} IN ({_in_list(CURRENCY_CODES)}))",
        "country_n": f"count(*) FILTER (WHERE {v} IN ({_in_list(COUNTRY_CODES)}))",
        "frac_max": (
            f"max(length(regexp_extract({v}, '\\.(\\d+)', 1))) FILTER (WHERE {_rx(v, RE_DEC)})"
        ),
        "int_digits_max": (
            f"max(length(regexp_extract({v}, '^[+-]?(\\d*)', 1))) FILTER (WHERE {_rx(v, RE_DEC)})"
        ),
    }
    return ", ".join(f"{expr} AS {k}_{i}" for k, expr in parts.items())


def _pass1(con, source_sql: str, columns: List[Dict[str, str]], row_count: int, cfg: ProfileConfig) -> Dict[str, Dict[str, Any]]:
    exact = row_count <= cfg.exact_distinct_rows
    stats: Dict[str, Dict[str, Any]] = {}
    for start in range(0, len(columns), cfg.chunk_columns):
        chunk = columns[start:start + cfg.chunk_columns]
        selects = ", ".join(
            f"NULLIF(TRIM(CAST({_q(c['name'])} AS VARCHAR)), '') AS v{i}" for i, c in enumerate(chunk)
        )
        aggs = ", ".join(_aggregates(i, exact) for i in range(len(chunk)))
        sql = f"WITH t AS (SELECT {selects} FROM {source_sql}) SELECT {aggs} FROM t"
        cursor = con.execute(sql)
        names = [d[0] for d in cursor.description]
        row = dict(zip(names, cursor.fetchone()))
        for i, c in enumerate(chunk):
            prefix_len = len(f"_{i}")
            stats[c["name"]] = {
                key[:-prefix_len]: val for key, val in row.items() if key.endswith(f"_{i}") and key[:-prefix_len] in _STAT_KEYS
            }
            stats[c["name"]]["_exact"] = exact
    return stats


_STAT_KEYS = {
    "nn", "dist", "len_min", "len_max", "len_avg", "int_n", "lead0_n", "dec_n", "comma_n", "bool_n",
    "iso_n", "ts_n", "slash_n", "first_gt12", "second_gt12", "email_n", "url_n", "uuid_n", "phone_n",
    "currency_n", "country_n", "frac_max", "int_digits_max", "natid_n", "iban_n", "ipv4_n",
}


# --------------------------------------------------------------------------
# Type inference from the pass-1 counts
# --------------------------------------------------------------------------

def infer_type(stats: Dict[str, Any], physical_type: str, cfg: ProfileConfig) -> Dict[str, Any]:
    """Return inferred type plus parse rate and notes, from counts only."""
    nn = stats["nn"] or 0
    notes: Dict[str, Any] = {}
    if nn == 0:
        return {"inferred_type": "EMPTY", "parse_rate": None, "notes": notes}

    if physical_type.upper() != "VARCHAR":
        return {"inferred_type": physical_type.upper(), "parse_rate": 1.0, "notes": {"native_type": True}}

    thr = cfg.parse_threshold
    rate = lambda n: (n or 0) / nn  # noqa: E731retrun n


    if rate(stats["bool_n"]) >= thr and (stats["dist"] or 0) <= 2:
        return {"inferred_type": "BOOLEAN", "parse_rate": rate(stats["bool_n"]), "notes": notes}

    if rate(stats["int_n"]) >= thr:
        if rate(stats["lead0_n"]) >= 0.01:
            notes["leading_zeros"] = True
            return {"inferred_type": "VARCHAR", "parse_rate": 1.0, "notes": notes}
        return {"inferred_type": "BIGINT", "parse_rate": rate(stats["int_n"]), "notes": notes}

    if rate(stats["dec_n"]) >= thr:
        scale = int(stats["frac_max"] or 0)
        precision = int(stats["int_digits_max"] or 0) + scale
        notes.update({"scale": scale, "precision": precision})
        return {"inferred_type": "DECIMAL", "parse_rate": rate(stats["dec_n"]), "notes": notes}

    if rate(stats["comma_n"]) >= thr:
        notes["decimal_separator"] = ","
        return {"inferred_type": "DECIMAL", "parse_rate": rate(stats["comma_n"]), "notes": notes}

    if rate(stats["ts_n"]) >= thr:
        return {"inferred_type": "TIMESTAMP", "parse_rate": rate(stats["ts_n"]), "notes": notes}

    if rate(stats["iso_n"]) >= thr:
        return {"inferred_type": "DATE", "parse_rate": rate(stats["iso_n"]), "notes": {"date_order": "iso"}}

    if rate(stats["slash_n"]) >= thr:
        first, second = stats["first_gt12"] or 0, stats["second_gt12"] or 0
        if first > 0 and second == 0:
            order = "day_first"
        elif second > 0 and first == 0:
            order = "month_first"
        else:
            order = "ambiguous"  # no value above 12 in either position, or evidence in both
        notes["date_order"] = order
        if order == "ambiguous":
            notes["needs_review"] = True
        return {"inferred_type": "DATE", "parse_rate": rate(stats["slash_n"]), "notes": notes}

    return {"inferred_type": "VARCHAR", "parse_rate": 1.0, "notes": notes}


# --------------------------------------------------------------------------
# Pass 2: per-column detail that depends on the inferred type
# --------------------------------------------------------------------------

def _numeric_detail(con, base_sql: str, col: str, comma: bool) -> Dict[str, Any]:
    expr = f"TRY_CAST(replace(replace({col}, '.', ''), ',', '.') AS DOUBLE)" if comma else f"TRY_CAST({col} AS DOUBLE)"
    pattern = RE_COMMA_DEC if comma else RE_DEC
    row = con.execute(
        f"SELECT min(x), max(x), avg(x), stddev_samp(x), quantile_cont(x, [0.01, 0.25, 0.5, 0.75, 0.99]) "
        f"FROM (SELECT {expr} AS x FROM ({base_sql}) WHERE {_rx(col, pattern)})"
    ).fetchone()
    if row[0] is None:
        return {}
    q = row[4]
    return {
        "min": row[0], "max": row[1], "mean": row[2], "stddev": row[3],
        "p01": q[0], "p25": q[1], "p50": q[2], "p75": q[3], "p99": q[4],
    }


def _date_detail(con, base_sql: str, col: str, inferred: str, order: str) -> Dict[str, Any]:
    if inferred == "TIMESTAMP":
        expr, pattern = f"TRY_CAST({col} AS TIMESTAMP)", RE_TS
    elif order == "iso":
        expr, pattern = f"TRY_CAST({col} AS DATE)", RE_ISO_DATE
    elif order in {"day_first", "month_first"}:
        fmt = "%d/%m/%Y" if order == "day_first" else "%m/%d/%Y"
        expr = f"TRY_CAST(try_strptime(regexp_replace({col}, '[.-]', '/', 'g'), {_lit(fmt)}) AS DATE)"
        pattern = RE_SLASH_DATE
    else:
        return {}
    row = con.execute(
        f"SELECT min(x), max(x) FROM (SELECT {expr} AS x FROM ({base_sql}) WHERE {_rx(col, pattern)})"
    ).fetchone()
    return {"min": str(row[0]), "max": str(row[1])} if row[0] is not None else {}


def _top_values(con, base_sql: str, col: str, cfg: ProfileConfig) -> List[Dict[str, Any]]:
    rows = con.execute(
        f"SELECT substr({col}, 1, {cfg.max_value_chars}) AS val, count(*) AS n FROM ({base_sql}) "
        f"WHERE {col} IS NOT NULL GROUP BY 1 ORDER BY n DESC, val LIMIT {cfg.top_k}"
    ).fetchall()
    return [{"value": r[0], "count": int(r[1])} for r in rows]


# --------------------------------------------------------------------------
# Public API
# --------------------------------------------------------------------------

def _source_info(con, path: Path) -> Dict[str, Any]:
    """Read the landing metadata (format, original names, dialect) that ingestion wrote into the Parquet file."""
    try:
        rows = con.execute("SELECT key, value FROM parquet_kv_metadata(?)", [str(path)]).fetchall()
    except duckdb.Error:
        return {}
    kv = {(k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v) for k, v in rows}
    info: Dict[str, Any] = {}
    if "atlas.source_format" in kv:
        info["format"] = kv["atlas.source_format"]
    if "atlas.source_file" in kv:
        info["file"] = kv["atlas.source_file"]
    for key, field_name in (("atlas.column_mapping", "column_mapping"), ("atlas.dialect", "dialect")):
        if key in kv:
            try:
                info[field_name] = json.loads(kv[key])
            except ValueError:
                pass
    return info


def profile_parquet(
    path: Path,
    tenant_id: str,
    dataset: str,
    config: Optional[ProfileConfig] = None,
) -> Dict[str, Any]:
    """Profile every non-lineage column of a Bronze Parquet file."""
    cfg = config or ProfileConfig()
    source_sql = f"read_parquet({_lit(str(path))}, hive_partitioning = false)"

    with duckdb.connect() as con:
        described = con.execute(f"DESCRIBE SELECT * FROM {source_sql}").fetchall()
        columns = [{"name": r[0], "type": r[1]} for r in described if r[0] not in LINEAGE_COLUMNS]
        row_count = int(con.execute(f"SELECT count(*) FROM {source_sql}").fetchone()[0])
        source_info = _source_info(con, path)

        pass1 = _pass1(con, source_sql, columns, row_count, cfg) if row_count and columns else {}
        profiled: List[Dict[str, Any]] = []

        for position, col in enumerate(columns, start=1):
            name, ptype = col["name"], col["type"]
            s = pass1.get(name)
            if s is None:  # empty file
                profiled.append({"name": name, "position": position, "physical_type": ptype, "inferred_type": "EMPTY",
                                 "null_count": 0, "null_rate": None, "flags": ["empty_dataset"]})
                continue

            nn = int(s["nn"] or 0)
            nulls = row_count - nn
            inferred = infer_type(s, ptype, cfg)
            itype, notes = inferred["inferred_type"], dict(inferred["notes"])
            distinct = int(s["dist"] or 0)
            qcol = "v"
            base_sql = f"SELECT NULLIF(TRIM(CAST({_q(name)} AS VARCHAR)), '') AS v FROM {source_sql}"

            entry: Dict[str, Any] = {
                "name": name,
                "position": position,
                "physical_type": ptype,
                "inferred_type": itype,
                "parse_rate": inferred["parse_rate"],
                "null_count": nulls,
                "null_rate": nulls / row_count,
                "distinct_count": distinct,
                "distinct_exact": bool(s["_exact"]),
                "unique_ratio": (distinct / nn) if nn else None,
                "length": {"min": s["len_min"], "max": s["len_max"], "avg": s["len_avg"]},
            }
            entry.update({k: v for k, v in notes.items()})

            patterns = {
                "email": s["email_n"], "phone": s["phone_n"], "url": s["url_n"], "uuid": s["uuid_n"],
                "currency_code": s["currency_n"], "country_code": s["country_n"],
                "national_id": s["natid_n"], "iban": s["iban_n"], "ip_address": s["ipv4_n"],
            }
            shares = {k: round(v / nn, 4) for k, v in patterns.items() if nn and v and v / nn >= cfg.pattern_min_share}
            if shares:
                entry["patterns"] = shares

            flags: List[str] = []
            pii = bool(PII_PATTERNS & set(shares)) or name_pii_hint(name) is not None
            if pii:
                flags.append("pii_hint")
            if nn == 0 or distinct == 1 and nulls == 0:
                flags.append("constant" if nn else "empty")
            elif nn and (nulls / row_count) >= cfg.mostly_null_rate:
                flags.append("mostly_null")
            if notes.get("leading_zeros"):
                flags.append("leading_zeros")
            if notes.get("needs_review"):
                flags.append("ambiguous_date")
            if notes.get("decimal_separator") == ",":
                flags.append("comma_decimal")
            if nn and nulls == 0 and distinct == row_count:
                flags.append("unique_key_candidate")

            # A long all-digit column (national ids, card numbers) is an identifier, and its min/max/
            # percentiles would be individual real values.
            long_numeric = itype in {"BIGINT", "HUGEINT"} and (s["len_min"] or 0) >= LONG_NUMERIC_ID_DIGITS
            if long_numeric:
                flags.append("long_numeric_identifier")

            if nn and not pii and not long_numeric:
                if itype in {"BIGINT", "DECIMAL", "INTEGER", "DOUBLE", "FLOAT", "HUGEINT", "SMALLINT", "TINYINT"} or itype.startswith("DECIMAL"):
                    numeric = _numeric_detail(con, base_sql, qcol, notes.get("decimal_separator") == ",")
                    if numeric:
                        entry["numeric"] = numeric
                    if itype == "BIGINT" and distinct <= 2:
                        vals = {r[0] for r in con.execute(f"SELECT DISTINCT v FROM ({base_sql}) WHERE v IS NOT NULL").fetchall()}
                        if vals <= {"0", "1"}:
                            flags.append("possible_boolean")
                elif itype in {"DATE", "TIMESTAMP"} or itype.startswith("TIMESTAMP") or itype == "DATE":
                    temporal = _date_detail(con, base_sql, qcol, itype if itype in {"DATE", "TIMESTAMP"} else "TIMESTAMP", notes.get("date_order", "iso"))
                    if temporal:
                        entry["temporal"] = temporal

            if nn:
                low_card = distinct <= cfg.top_values_max_distinct and distinct / nn <= cfg.top_values_max_ratio
                # Default-deny: raw values are read only for columns that pass the privacy policy, and
                # never stored for the rest (no free-text samples at all: nothing consumes them).
                withheld = precheck_value_retention(
                    name=name, inferred_type=itype, distinct=distinct, non_null=nn, flags=flags, low_cardinality=low_card,
                )
                if withheld is None:
                    candidates = _top_values(con, base_sql, qcol, cfg)
                    withheld = check_values(t["value"] for t in candidates)
                    if withheld is None:
                        entry["top_values"] = candidates
                if withheld is not None:
                    entry["values_withheld"] = withheld

            entry["flags"] = flags
            profiled.append(entry)

    return {
        "profile_version": PROFILE_VERSION,
        "profiled_at": datetime.now(timezone.utc).isoformat(),
        "tenant_id": tenant_id,
        "dataset": dataset,
        "row_count": row_count,
        "column_count": len(profiled),
        "source": source_info,
        "config": {
            "parse_threshold": cfg.parse_threshold,
            "exact_distinct_rows": cfg.exact_distinct_rows,
            "top_values_max_distinct": cfg.top_values_max_distinct,
        },
        "privacy": {
            "values": "default_deny",
            "retained_columns": sum(1 for c in profiled if "top_values" in c),
            "withheld_columns": sum(1 for c in profiled if "values_withheld" in c),
        },
        "key_candidates": [c["name"] for c in profiled if "unique_key_candidate" in c.get("flags", [])],
        "columns": profiled,
    }


def profile_to_json(profile: Dict[str, Any]) -> str:
    return json.dumps(profile, ensure_ascii=False, default=str)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Profile a Bronze Parquet file.")
    parser.add_argument("parquet")
    parser.add_argument("--tenant", default="local")
    parser.add_argument("--dataset", default=None)
    args = parser.parse_args()
    result = profile_parquet(Path(args.parquet), args.tenant, args.dataset or Path(args.parquet).stem)
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
