"""Silver transformation for the returns dataset."""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from transform.silver.quality import (
    QualityEvaluationResult,
    QualityRule,
    apply_reference_anti_check,
    evaluate_and_partition,
    is_blank,
)


def transform_returns(
    df: DataFrame,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    order_items_df: Optional[DataFrame] = None,
    processing_timestamp: Optional[str] = None,
) -> QualityEvaluationResult:
    """Clean, validate references/refunds, and deduplicate returns records."""
    checked_df = apply_reference_anti_check(
        df=df,
        fk_column="order_item_id",
        ref_df=order_items_df,
        ref_column="order_item_id",
        flag_col="_atlas_ref_missing_order_item",
    )

    rules = [
        QualityRule(
            rule_id="RET_NULL_ID",
            reason="return_id is required and cannot be null or blank",
            invalid_condition=is_blank("return_id"),
        ),
        QualityRule(
            rule_id="RET_NULL_ORDER_ITEM_ID",
            reason="order_item_id is required and cannot be null or blank",
            invalid_condition=is_blank("order_item_id"),
        ),
        QualityRule(
            rule_id="RET_NULL_DATE",
            reason="return_date is required and cannot be null",
            invalid_condition=F.col("return_date").isNull(),
        ),
        QualityRule(
            rule_id="RET_INVALID_REFUND",
            reason="refund_amount must be non-null and >= 0",
            invalid_condition=F.col("refund_amount").isNull() | (F.col("refund_amount") < 0),
        ),
        QualityRule(
            rule_id="RET_INVALID_ORDER_ITEM_REF",
            reason="order_item_id does not exist in tenant Silver order_items",
            invalid_condition=F.col("_atlas_ref_missing_order_item"),
        ),
    ]
    return evaluate_and_partition(
        df=checked_df,
        dataset="returns",
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        rules=rules,
        key_columns=("return_id",),
        lowercase_cols=("reason",),
        tie_breaker_cols=("return_date",),
        processing_timestamp=processing_timestamp,
    )
