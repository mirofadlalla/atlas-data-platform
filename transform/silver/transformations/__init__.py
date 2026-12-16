"""Registry of dataset-specific Silver transformations."""

from typing import Any, Callable, Dict, Optional

from pyspark.sql import DataFrame

from transform.silver.quality import QualityEvaluationResult, evaluate_and_partition
from transform.silver.transformations.customers import transform_customers
from transform.silver.transformations.order_items import transform_order_items
from transform.silver.transformations.orders import transform_orders
from transform.silver.transformations.products import transform_products
from transform.silver.transformations.returns import transform_returns

# Execution order ensures parent datasets are processed before child FK checks.
DATASET_EXECUTION_ORDER = (
    "customers",
    "products",
    "orders",
    "order_items",
    "returns",
)


def transform_generic_dataset(
    df: DataFrame,
    dataset: str,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    processing_timestamp: Optional[str] = None,
) -> QualityEvaluationResult:
    """Fallback Silver standardization for newly onboarded datasets without custom rules."""
    return evaluate_and_partition(
        df=df,
        dataset=dataset,
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        rules=(),
        key_columns=(),
        processing_timestamp=processing_timestamp,
    )


def apply_dataset_transformation(
    dataset: str,
    df: DataFrame,
    ingestion_run_id: str,
    transformation_version: str,
    schema_version: int,
    reference_dfs: Optional[Dict[str, DataFrame]] = None,
    processing_timestamp: Optional[str] = None,
    spec=None,
    contract: Optional[Dict[str, Any]] = None,
    legacy: bool = False,
) -> QualityEvaluationResult:
    """Run the declarative engine when a spec exists; otherwise generic standardization.

    The hand-written per-dataset code below is chosen *by dataset name*, so it only runs when
    ``legacy=True`` (ATLAS_SILVER_ENGINE=legacy). Otherwise a dataset called ``orders`` is not
    special: its behaviour comes from its contract or an explicitly enabled domain pack."""
    refs = reference_dfs or {}
    if spec is not None:
        from transform.silver.engine.compiler import transform_with_spec

        return transform_with_spec(
            df=df,
            dataset=dataset,
            spec=spec,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=schema_version,
            refs=refs,
            contract=contract,
            processing_timestamp=processing_timestamp,
        )
    if not legacy:
        return transform_generic_dataset(
            df=df,
            dataset=dataset,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=schema_version,
            processing_timestamp=processing_timestamp,
        )
    if dataset == "customers":
        return transform_customers(
            df=df,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=schema_version,
            processing_timestamp=processing_timestamp,
        )
    if dataset == "products":
        return transform_products(
            df=df,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=schema_version,
            processing_timestamp=processing_timestamp,
        )
    if dataset == "orders":
        return transform_orders(
            df=df,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=schema_version,
            customers_df=refs.get("customers"),
            processing_timestamp=processing_timestamp,
        )
    if dataset == "order_items":
        return transform_order_items(
            df=df,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=schema_version,
            orders_df=refs.get("orders"),
            products_df=refs.get("products"),
            processing_timestamp=processing_timestamp,
        )
    if dataset == "returns":
        return transform_returns(
            df=df,
            ingestion_run_id=ingestion_run_id,
            transformation_version=transformation_version,
            schema_version=schema_version,
            order_items_df=refs.get("order_items"),
            processing_timestamp=processing_timestamp,
        )
    return transform_generic_dataset(
        df=df,
        dataset=dataset,
        ingestion_run_id=ingestion_run_id,
        transformation_version=transformation_version,
        schema_version=schema_version,
        processing_timestamp=processing_timestamp,
    )


__all__ = [
    "DATASET_EXECUTION_ORDER",
    "apply_dataset_transformation",
    "transform_customers",
    "transform_generic_dataset",
    "transform_order_items",
    "transform_orders",
    "transform_products",
    "transform_returns",
]
