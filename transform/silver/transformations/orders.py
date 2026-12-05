"""Silver transformation for the orders dataset."""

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

VALID_ORDER_STATUSES = ("pending", "processing", "shipped", "delivered", "cancelled")


def transform_orders(
    df: DataFrame,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    customers_df: Optional[DataFrame] = None,
    processing_timestamp: Optional[str] = None,
) -> QualityEvaluationResult:
    """Clean, validate, preserve evolved columns, and deduplicate orders records."""
    checked_df = apply_reference_anti_check(
        df=df,
        fk_column="customer_id",
        ref_df=customers_df,
        ref_column="customer_id",
        flag_col="_atlas_ref_missing_customer",
    )

    norm_status = F.lower(F.trim(F.col("status")))
    rules = [
        QualityRule(
            rule_id="ORD_NULL_ID",
            reason="order_id is required and cannot be null or blank",
            invalid_condition=is_blank("order_id"),
        ),
        QualityRule(
            rule_id="ORD_NULL_CUSTOMER_ID",
            reason="customer_id is required and cannot be null or blank",
            invalid_condition=is_blank("customer_id"),
        ),
        QualityRule(
            rule_id="ORD_NULL_DATE",
            reason="order_date is required and cannot be null",
            invalid_condition=F.col("order_date").isNull(),
        ),
        QualityRule(
            rule_id="ORD_INVALID_STATUS",
            reason=f"status must be one of {VALID_ORDER_STATUSES}",
            invalid_condition=is_blank("status") | (~norm_status.isin(*VALID_ORDER_STATUSES)),
        ),
        QualityRule(
            rule_id="ORD_INVALID_TOTAL",
            reason="total_amount must be non-null and >= 0",
            invalid_condition=F.col("total_amount").isNull() | (F.col("total_amount") < 0),
        ),
        QualityRule(
            rule_id="ORD_INVALID_CUSTOMER_REF",
            reason="customer_id does not exist in tenant Silver customers",
            invalid_condition=F.col("_atlas_ref_missing_customer"),
        ),
    ]
    tie_breakers = [c for c in ("source_updated_at", "order_date") if c in df.columns]
    return evaluate_and_partition(
        df=checked_df,
        dataset="orders",
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        rules=rules,
        key_columns=("order_id",),
        lowercase_cols=("status", "sales_channel"),
        uppercase_cols=("currency",),
        tie_breaker_cols=tie_breakers,
        processing_timestamp=processing_timestamp,
    )
