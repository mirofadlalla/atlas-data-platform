"""Silver transformation for the customers dataset."""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from transform.silver.quality import (
    QualityEvaluationResult,
    QualityRule,
    evaluate_and_partition,
    is_blank,
    trimmed_or_null,
)

EMAIL_REGEX = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"


def transform_customers(
    df: DataFrame,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    processing_timestamp: Optional[str] = None,
) -> QualityEvaluationResult:
    """Clean, validate, and deduplicate customers records."""
    clean_email = trimmed_or_null("email")
    rules = [
        QualityRule(
            rule_id="CUST_NULL_ID",
            reason="customer_id is required and cannot be null or blank",
            invalid_condition=is_blank("customer_id"),
        ),
        QualityRule(
            rule_id="CUST_INVALID_EMAIL",
            reason="email format is invalid",
            invalid_condition=clean_email.isNotNull() & (~clean_email.rlike(EMAIL_REGEX)),
        ),
    ]
    return evaluate_and_partition(
        df=df,
        dataset="customers",
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        rules=rules,
        key_columns=("customer_id",),
        lowercase_cols=("email",),
        tie_breaker_cols=("created_at",),
        processing_timestamp=processing_timestamp,
    )
