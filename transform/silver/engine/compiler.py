"""Compile a DatasetSpec (and an optional contract) into Spark quality rules and run it.

Rule semantics match the original hand-written transformations:
* ``required``       blank/NULL for text columns, NULL for typed columns
* ``min_value``      NULL or below the minimum (or at/below it when ``exclusive``)
* ``allowed_values`` blank, or not in the set after trim + lower-case
* ``pattern``        non-blank value that does not match the regex
* ``foreign_key``    non-blank value missing from the parent dataset's Silver output
Contract-only rules add ``cast_failed``, ``value_range`` and ``date_plausible``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import NumericType, StringType

from transform.silver.engine.spec import DatasetSpec, RuleSpec
from transform.silver.quality import (
    QualityEvaluationResult,
    QualityRule,
    apply_reference_anti_check,
    evaluate_and_partition,
    is_blank,
    trimmed_or_null,
)

CAST_FLAG_PREFIX = "_atlas_cast_fail_"
REF_FLAG_PREFIX = "_atlas_ref_missing_"


# --------------------------------------------------------------------------
# contract typing (try_cast, never raises)
# --------------------------------------------------------------------------

def _cast_expression(raw: Column, target: str, parse: Dict[str, Any]) -> Column:
    ttype = target.upper()
    if ttype.startswith("DECIMAL"):
        if parse.get("decimal_separator") == ",":
            raw = F.regexp_replace(F.regexp_replace(raw, r"\.", ""), ",", ".")
        return raw.try_cast(ttype.lower())
    if ttype == "DATE":
        order = parse.get("date_order")
        if order in {"day_first", "month_first"}:
            fmt = "d/M/yyyy" if order == "day_first" else "M/d/yyyy"
            return F.to_date(F.try_to_timestamp(F.regexp_replace(raw, r"[.-]", "/"), F.lit(fmt)))
        return raw.try_cast("date")
    if ttype == "BOOLEAN":
        lowered = F.lower(raw)
        trues = [v.lower() for v in parse.get("true_values", ["true", "yes", "y", "t", "1"])]
        falses = [v.lower() for v in parse.get("false_values", ["false", "no", "n", "f", "0"])]
        return F.when(lowered.isin(*trues), F.lit(True)).when(lowered.isin(*falses), F.lit(False))
    return raw.try_cast(ttype.lower())


def apply_contract_types(df: DataFrame, contract: Dict[str, Any]) -> DataFrame:
    """Trim, then ``try_cast`` every text column whose contract type is not STRING.

    A value that is present but does not parse becomes NULL and sets
    ``_atlas_cast_fail_<column>`` so the ``CAST_FAILED:<column>`` rule quarantines the row.
    Columns already typed (by the canonical resolver or a typed source) are left alone, and
    contract columns missing from the data are added as NULL.
    """
    for col in contract["columns"]:
        name, target = col["name"], col["target_type"]
        if name not in df.columns:
            ttype = "string" if target.upper() == "STRING" else target.lower()
            df = df.withColumn(name, F.lit(None).cast(ttype))
            continue
        if target.upper() == "STRING" or not isinstance(df.schema[name].dataType, StringType):
            continue
        raw = trimmed_or_null(name)
        typed = _cast_expression(raw, target, col.get("parse", {}))
        df = df.withColumn(f"{CAST_FLAG_PREFIX}{name}", raw.isNotNull() & typed.isNull()).withColumn(name, typed)
    return df


# --------------------------------------------------------------------------
# rule compilation
# --------------------------------------------------------------------------

@dataclass
class CompiledSpec:
    df: DataFrame
    hard_rules: List[QualityRule]
    soft_rules: List[QualityRule]


def _is_numeric(df: DataFrame, column: str) -> bool:
    return column in df.columns and isinstance(df.schema[column].dataType, NumericType)


def _condition(df: DataFrame, rule: RuleSpec) -> Optional[Column]:
    """Invalid-row condition for one rule, or None when it cannot apply to this data."""
    col, p = rule.column, rule.params
    if rule.type == "cast_failed":
        flag = f"{CAST_FLAG_PREFIX}{col}"
        return F.col(flag) if flag in df.columns else None
    if col not in df.columns:
        return None
    if rule.type == "required":
        return is_blank(col) if isinstance(df.schema[col].dataType, StringType) else F.col(col).isNull()
    if rule.type == "min_value":
        if not _is_numeric(df, col):
            return None
        minimum = p["min"]
        below = (F.col(col) <= minimum) if p.get("exclusive") else (F.col(col) < minimum)
        return F.col(col).isNull() | below
    if rule.type == "value_range":
        if not _is_numeric(df, col):
            return None
        out = F.lit(False)
        if p.get("min") is not None:
            out = out | (F.col(col) < p["min"])
        if p.get("max") is not None:
            out = out | (F.col(col) > p["max"])
        return F.col(col).isNotNull() & out
    if rule.type == "allowed_values":
        values = [str(v).strip().lower() for v in p["values"]]
        normalized = F.lower(F.trim(F.col(col).cast(StringType())))
        if p.get("null_ok"):
            return F.col(col).isNotNull() & (~normalized.isin(*values))
        return is_blank(col) | (~normalized.isin(*values))
    if rule.type == "pattern":
        cleaned = trimmed_or_null(col)
        return cleaned.isNotNull() & (~cleaned.rlike(p["regex"]))
    if rule.type == "date_plausible":
        if not isinstance(df.schema[col].dataType, StringType) and col in df.columns:
            not_before = F.lit(p.get("not_before", "1990-01-01")).cast("date")
            after = p.get("not_after", "today+1d")
            not_after = F.date_add(F.current_date(), 1) if after == "today+1d" else F.lit(after).cast("date")
            as_date = F.col(col).cast("date")
            return F.col(col).isNotNull() & ((as_date < not_before) | (as_date > not_after))
        return None
    return None


def compile_spec(df: DataFrame, spec: DatasetSpec, refs: Optional[Dict[str, DataFrame]] = None) -> CompiledSpec:
    refs = refs or {}
    hard: List[QualityRule] = []
    soft: List[QualityRule] = []
    for rule in spec.rules:
        if rule.type == "foreign_key":
            parent = rule.params["parent"]
            flag = rule.params.get("flag") or f"{REF_FLAG_PREFIX}{rule.column}_{parent}"
            df = apply_reference_anti_check(
                df=df,
                fk_column=rule.column,
                ref_df=refs.get(parent),
                ref_column=rule.params["parent_column"],
                flag_col=flag,
            )
            cond: Optional[Column] = F.col(flag)
        else:
            cond = _condition(df, rule)
        if cond is None:
            continue
        reason = rule.reason or _default_reason(rule)
        target = hard if rule.rejects else soft
        target.append(QualityRule(rule_id=rule.id, reason=reason, invalid_condition=cond))
    return CompiledSpec(df=df, hard_rules=hard, soft_rules=soft)


def _default_reason(rule: RuleSpec) -> str:
    return {
        "required": f"{rule.column} is required and cannot be null or blank",
        "cast_failed": f"{rule.column} could not be parsed as its contract type",
        "min_value": f"{rule.column} is below the allowed minimum",
        "value_range": f"{rule.column} is outside the range seen when the rule was learned",
        "allowed_values": f"{rule.column} is not in the known value set",
        "pattern": f"{rule.column} has an invalid format",
        "foreign_key": f"{rule.column} does not exist in {rule.params.get('parent')}",
        "date_plausible": f"{rule.column} is implausibly old or in the future",
    }.get(rule.type, f"{rule.column} failed {rule.type}")


def transform_with_spec(
    df: DataFrame,
    dataset: str,
    spec: DatasetSpec,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    refs: Optional[Dict[str, DataFrame]] = None,
    contract: Optional[Dict[str, Any]] = None,
    processing_timestamp: Optional[str] = None,
) -> QualityEvaluationResult:
    """Run one dataset through the shared quality/quarantine/dedup engine using a spec."""
    if contract is not None:
        df = apply_contract_types(df, contract)
    compiled = compile_spec(df, spec, refs)
    return evaluate_and_partition(
        df=compiled.df,
        dataset=dataset,
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        rules=compiled.hard_rules,
        soft_rules=compiled.soft_rules,
        key_columns=spec.key_columns,
        lowercase_cols=spec.lowercase_cols,
        uppercase_cols=spec.uppercase_cols,
        tie_breaker_cols=list(spec.tie_breakers),
        processing_timestamp=processing_timestamp,
    )
