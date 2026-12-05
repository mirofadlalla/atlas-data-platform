"""Silver transformation for the order_items dataset."""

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


def transform_order_items(
    df: DataFrame,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    orders_df: Optional[DataFrame] = None,
    products_df: Optional[DataFrame] = None,
    processing_timestamp: Optional[str] = None,
) -> QualityEvaluationResult:
    """Clean, validate references/quantities, and deduplicate order_items records."""
    checked_df = apply_reference_anti_check(
        df=df,
        fk_column="order_id",
        ref_df=orders_df,
        ref_column="order_id",
        flag_col="_atlas_ref_missing_order",
    )
    checked_df = apply_reference_anti_check(
        df=checked_df,
        fk_column="product_id",
        ref_df=products_df,
        ref_column="product_id",
        flag_col="_atlas_ref_missing_product",
    )

    rules = [
        QualityRule(
            rule_id="ITEM_NULL_ID",
            reason="order_item_id is required and cannot be null or blank",
            invalid_condition=is_blank("order_item_id"),
        ),
        QualityRule(
            rule_id="ITEM_NULL_ORDER_ID",
            reason="order_id is required and cannot be null or blank",
            invalid_condition=is_blank("order_id"),
        ),
        QualityRule(
            rule_id="ITEM_NULL_PRODUCT_ID",
            reason="product_id is required and cannot be null or blank",
            invalid_condition=is_blank("product_id"),
        ),
        QualityRule(
            rule_id="ITEM_INVALID_QUANTITY",
            reason="quantity must be non-null and greater than 0",
            invalid_condition=F.col("quantity").isNull() | (F.col("quantity") <= 0),
        ),
        QualityRule(
            rule_id="ITEM_INVALID_UNIT_PRICE",
            reason="unit_price must be non-null and >= 0",
            invalid_condition=F.col("unit_price").isNull() | (F.col("unit_price") < 0),
        ),
        QualityRule(
            rule_id="ITEM_INVALID_SUBTOTAL",
            reason="subtotal must be non-null and >= 0",
            invalid_condition=F.col("subtotal").isNull() | (F.col("subtotal") < 0),
        ),
        QualityRule(
            rule_id="ITEM_INVALID_ORDER_REF",
            reason="order_id does not exist in tenant Silver orders",
            invalid_condition=F.col("_atlas_ref_missing_order"),
        ),
        QualityRule(
            rule_id="ITEM_INVALID_PRODUCT_REF",
            reason="product_id does not exist in tenant Silver products",
            invalid_condition=F.col("_atlas_ref_missing_product"),
        ),
    ]
    return evaluate_and_partition(
        df=checked_df,
        dataset="order_items",
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        rules=rules,
        key_columns=("order_item_id",),
        processing_timestamp=processing_timestamp,
    )
