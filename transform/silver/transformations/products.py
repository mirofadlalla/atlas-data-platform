"""Silver transformation for the products dataset."""

from typing import Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from transform.silver.quality import (
    QualityEvaluationResult,
    QualityRule,
    evaluate_and_partition,
    is_blank,
)


def transform_products(
    df: DataFrame,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    processing_timestamp: Optional[str] = None,
) -> QualityEvaluationResult:
    """Clean, validate, and deduplicate products records."""
    rules = [
        QualityRule(
            rule_id="PROD_NULL_ID",
            reason="product_id is required and cannot be null or blank",
            invalid_condition=is_blank("product_id"),
        ),
        QualityRule(
            rule_id="PROD_NULL_NAME",
            reason="product_name is required and cannot be null or blank",
            invalid_condition=is_blank("product_name"),
        ),
        QualityRule(
            rule_id="PROD_INVALID_PRICE",
            reason="unit_price must be non-null and greater than 0",
            invalid_condition=F.col("unit_price").isNull() | (F.col("unit_price") <= 0),
        ),
    ]
    return evaluate_and_partition(
        df=df,
        dataset="products",
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        rules=rules,
        key_columns=("product_id",),
        processing_timestamp=processing_timestamp,
    )
