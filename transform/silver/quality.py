"""Reusable PySpark data quality evaluation, quarantine formatting, and deduplication."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


@dataclass(frozen=True)
class QualityRule:
    """Single declarative Spark quality check."""

    rule_id: str
    reason: str
    invalid_condition: Column


@dataclass
class QualityEvaluationResult:
    """Result of evaluating quality rules and deterministic deduplication on a dataset."""

    cleaned_df: DataFrame
    quarantine_df: DataFrame
    input_rows: int
    accepted_rows: int
    rejected_rows: int
    deduplicated_rows: int
    cleaned_rows: int
    rule_rejection_counts: Dict[str, int] = field(default_factory=dict)
    # Observe-mode rules: rows that would fail, counted but never rejected.
    soft_rule_counts: Dict[str, int] = field(default_factory=dict)


def trimmed_or_null(col_name: str) -> Column:
    """Trim whitespace and convert blank strings to NULL."""
    trimmed = F.trim(F.col(col_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast(StringType())).otherwise(trimmed)


def is_blank(col_name: str) -> Column:
    """True when column is NULL or blank after trimming."""
    return F.col(col_name).isNull() | (F.length(F.trim(F.col(col_name))) == 0)


def normalize_string_columns(
    df: DataFrame,
    lowercase_cols: Iterable[str] = (),
    uppercase_cols: Iterable[str] = (),
    exclude_cols: Iterable[str] = ("tenant_id", "dataset", "source_file", "source_s3_key"),
) -> DataFrame:
    """Trim all string columns, convert empty strings to NULL, and apply case rules."""
    lower_set = set(lowercase_cols)
    upper_set = set(uppercase_cols)
    exclude_set = set(exclude_cols)

    exprs = []
    for field_spec in df.schema.fields:
        name = field_spec.name
        if isinstance(field_spec.dataType, StringType) and name not in exclude_set:
            expr = trimmed_or_null(name)
            if name in lower_set:
                expr = F.lower(expr)
            elif name in upper_set:
                expr = F.upper(expr)
            exprs.append(expr.alias(name))
        else:
            exprs.append(F.col(name))
    return df.select(*exprs)


def deduplicate_deterministic(
    df: DataFrame,
    key_columns: Sequence[str],
    tie_breaker_cols: Optional[Sequence[str]] = None,
    accepted_count: Optional[int] = None,
) -> Tuple[DataFrame, int]:
    """Deduplicate accepted rows deterministically without wall-clock randomness."""
    if not key_columns or any(k not in df.columns for k in key_columns):
        return df, 0

    resolved_accepted = accepted_count if accepted_count is not None else df.count()
    if resolved_accepted == 0:
        return df, 0

    order_exprs: List[Column] = []
    if "ingested_at" in df.columns:
        order_exprs.append(F.col("ingested_at").desc_nulls_last())
    if "source_file" in df.columns:
        order_exprs.append(F.col("source_file").asc_nulls_last())
    if tie_breaker_cols:
        for col_name in tie_breaker_cols:
            if col_name in df.columns:
                order_exprs.append(F.col(col_name).desc_nulls_last())

    # Full-row canonical hash guarantees deterministic tie-breaking across Spark partitions
    stable_cols = sorted(c for c in df.columns if not c.startswith("_atlas_"))
    row_digest = F.sha2(
        F.concat_ws(
            "||",
            *(F.coalesce(F.col(c).cast(StringType()), F.lit("__NULL__")) for c in stable_cols),
        ),
        256,
    )
    order_exprs.append(row_digest.asc())

    win = Window.partitionBy(*(F.col(k) for k in key_columns)).orderBy(*order_exprs)
    deduped = (
        df.withColumn("_atlas_rn", F.row_number().over(win))
        .filter(F.col("_atlas_rn") == 1)
        .drop("_atlas_rn")
    )
    cleaned_count = deduped.count()
    return deduped, resolved_accepted - cleaned_count


def apply_reference_anti_check(
    df: DataFrame,
    fk_column: str,
    ref_df: Optional[DataFrame],
    ref_column: str,
    flag_col: str,
) -> DataFrame:
    """Attach a boolean flag column marking rows whose non-null fk_column is absent in ref_df."""
    if ref_df is None or fk_column not in df.columns or ref_column not in ref_df.columns:
        return df.withColumn(flag_col, F.lit(False))

    distinct_refs = (
        ref_df.select(trimmed_or_null(ref_column).alias("_ref_key"))
        .filter(F.col("_ref_key").isNotNull())
        .distinct()
    )
    joined = df.join(
        F.broadcast(distinct_refs),
        trimmed_or_null(fk_column) == F.col("_ref_key"),
        how="left",
    )
    return joined.withColumn(
        flag_col,
        (~is_blank(fk_column)) & F.col("_ref_key").isNull(),
    ).drop("_ref_key")


def evaluate_and_partition(
    df: DataFrame,
    dataset: str,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    rules: Sequence[QualityRule],
    key_columns: Sequence[str],
    lowercase_cols: Iterable[str] = (),
    uppercase_cols: Iterable[str] = (),
    tie_breaker_cols: Optional[Sequence[str]] = None,
    processing_timestamp: Optional[str] = None,
    soft_rules: Sequence[QualityRule] = (),
) -> QualityEvaluationResult:
    """Evaluate quality rules, isolate quarantine rows, standardize & deduplicate valid rows.

    ``soft_rules`` are observe-only: they are counted over all input rows and reported
    in ``soft_rule_counts`` but never reject a row.
    """
    temp_cols = [c for c in df.columns if c.startswith("_atlas_")]
    source_cols = [c for c in df.columns if c not in temp_cols]

    if rules:
        rule_id_array = F.filter(
            F.array(*(F.when(r.invalid_condition, F.lit(r.rule_id)) for r in rules)),
            lambda x: x.isNotNull(),
        )
        reason_array = F.filter(
            F.array(*(F.when(r.invalid_condition, F.lit(r.reason)) for r in rules)),
            lambda x: x.isNotNull(),
        )
        evaluated = df.withColumn("_atlas_rule_ids", rule_id_array).withColumn(
            "_atlas_reasons", reason_array
        )
    else:
        evaluated = df.withColumn(
            "_atlas_rule_ids", F.array().cast("array<string>")
        ).withColumn("_atlas_reasons", F.array().cast("array<string>"))

    evaluated.cache()
    try:
        agg_exprs = [
            F.count(F.lit(1)).alias("input_rows"),
            F.sum(F.when(F.size("_atlas_rule_ids") > 0, 1).otherwise(0)).alias(
                "rejected_rows"
            ),
        ]
        for idx, rule in enumerate(rules):
            agg_exprs.append(
                F.sum(
                    F.when(
                        F.array_contains(F.col("_atlas_rule_ids"), rule.rule_id), 1
                    ).otherwise(0)
                ).alias(f"rule_{idx}")
            )
        for idx, rule in enumerate(soft_rules):
            agg_exprs.append(
                F.sum(F.when(rule.invalid_condition, 1).otherwise(0)).alias(f"soft_{idx}")
            )
        stats = evaluated.agg(*agg_exprs).collect()[0]

        input_rows = int(stats["input_rows"] or 0)
        rejected_rows = int(stats["rejected_rows"] or 0)
        accepted_rows = input_rows - rejected_rows
        rule_counts = {
            rule.rule_id: int(stats[f"rule_{idx}"] or 0)
            for idx, rule in enumerate(rules)
            if int(stats[f"rule_{idx}"] or 0) > 0
        }

        soft_counts = {
            rule.rule_id: int(stats[f"soft_{idx}"] or 0)
            for idx, rule in enumerate(soft_rules)
            if int(stats[f"soft_{idx}"] or 0) > 0
        }

        proc_ts = processing_timestamp or datetime.now(timezone.utc).isoformat()
        quarantine_source_expr = (
            F.col("_atlas_source_s3_key")
            if "_atlas_source_s3_key" in evaluated.columns
            else F.col("source_file")
        )
        quarantine_base_cols = [
            F.col(c) for c in source_cols if c not in {"tenant_id", "dataset"}
        ]
        quarantine_df = (
            evaluated.filter(F.size("_atlas_rule_ids") > 0)
            .select(
                *quarantine_base_cols,
                F.col("tenant_id"),
                F.lit(dataset).alias("dataset"),
                quarantine_source_expr.alias("source_s3_key"),
                F.lit(ingestion_run_id).alias("ingestion_run_id"),
                F.concat_ws("; ", F.col("_atlas_reasons")).alias("rejection_reason"),
                F.concat_ws("|", F.col("_atlas_rule_ids")).alias("validation_rule_id"),
                F.lit(proc_ts).alias("processing_timestamp"),
                F.lit(transformation_version).alias("transformation_version"),
            )
        )

        accepted_raw = evaluated.filter(F.size("_atlas_rule_ids") == 0).select(
            *(F.col(c) for c in source_cols)
        )
        standardized = normalize_string_columns(
            accepted_raw,
            lowercase_cols=lowercase_cols,
            uppercase_cols=uppercase_cols,
        )
        deduped_df, deduplicated_rows = deduplicate_deterministic(
            standardized,
            key_columns=key_columns,
            tie_breaker_cols=tie_breaker_cols,
            accepted_count=accepted_rows,
        )
        cleaned_rows = accepted_rows - deduplicated_rows

        silver_df = (
            deduped_df.withColumn("silver_schema_version", F.lit(int(schema_version)))
            .withColumn("silver_transformation_version", F.lit(transformation_version))
            .withColumn("silver_run_id", F.lit(ingestion_run_id))
        )
    finally:
        evaluated.unpersist()

    return QualityEvaluationResult(
        cleaned_df=silver_df,
        quarantine_df=quarantine_df,
        input_rows=input_rows,
        accepted_rows=accepted_rows,
        rejected_rows=rejected_rows,
        deduplicated_rows=deduplicated_rows,
        cleaned_rows=cleaned_rows,
        rule_rejection_counts=rule_counts,
        soft_rule_counts=soft_counts,
    )
