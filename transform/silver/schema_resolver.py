"""Physical-to-Canonical schema resolution and explicit casting for Silver."""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DataType,
    DateType,
    DecimalType,
    LongType,
    StringType,
    TimestampType,
)

from transform.silver.schema_registry import (
    SchemaEvolutionReport,
    is_type_evolution_compatible,
    spark_datatype_to_sql,
)


BRONZE_LINEAGE_COLUMNS: Tuple[str, ...] = (
    "tenant_id",
    "dataset",
    "source_file",
    "ingested_at",
)


@dataclass(frozen=True)
class CanonicalColumn:
    """Single column specification in a Silver canonical contract."""

    name: str
    data_type: DataType
    required: bool = True
    allow_missing_as_null: bool = False


@dataclass(frozen=True)
class CanonicalDatasetContract:
    """Canonical Silver schema contract for a dataset."""

    dataset: str
    columns: Tuple[CanonicalColumn, ...]
    allow_unknown_columns: bool = True

    @property
    def required_column_names(self) -> List[str]:
        return [col.name for col in self.columns if col.required]


CANONICAL_CONTRACTS: Dict[str, CanonicalDatasetContract] = {
    "customers": CanonicalDatasetContract(
        dataset="customers",
        columns=(
            CanonicalColumn("customer_id", StringType(), required=True),
            CanonicalColumn("first_name", StringType(), required=False, allow_missing_as_null=True),
            CanonicalColumn("last_name", StringType(), required=False, allow_missing_as_null=True),
            CanonicalColumn("email", StringType(), required=False, allow_missing_as_null=True),
            CanonicalColumn("country", StringType(), required=False, allow_missing_as_null=True),
            CanonicalColumn("created_at", DateType(), required=False, allow_missing_as_null=True),
        ),
    ),
    "products": CanonicalDatasetContract(
        dataset="products",
        columns=(
            CanonicalColumn("product_id", StringType(), required=True),
            CanonicalColumn("product_name", StringType(), required=True),
            CanonicalColumn("category", StringType(), required=False, allow_missing_as_null=True),
            CanonicalColumn("unit_price", DecimalType(18, 2), required=True),
        ),
    ),
    "orders": CanonicalDatasetContract(
        dataset="orders",
        columns=(
            CanonicalColumn("order_id", StringType(), required=True),
            CanonicalColumn("customer_id", StringType(), required=True),
            CanonicalColumn("order_date", DateType(), required=True),
            CanonicalColumn("status", StringType(), required=True),
            CanonicalColumn("total_amount", DecimalType(18, 2), required=True),
            CanonicalColumn("currency", StringType(), required=False, allow_missing_as_null=True),
            CanonicalColumn("sales_channel", StringType(), required=False, allow_missing_as_null=True),
            CanonicalColumn("source_updated_at", DateType(), required=False, allow_missing_as_null=True),
        ),
    ),
    "order_items": CanonicalDatasetContract(
        dataset="order_items",
        columns=(
            CanonicalColumn("order_item_id", StringType(), required=True),
            CanonicalColumn("order_id", StringType(), required=True),
            CanonicalColumn("product_id", StringType(), required=True),
            CanonicalColumn("quantity", LongType(), required=True),
            CanonicalColumn("unit_price", DecimalType(18, 2), required=True),
            CanonicalColumn("subtotal", DecimalType(18, 2), required=True),
        ),
    ),
    "returns": CanonicalDatasetContract(
        dataset="returns",
        columns=(
            CanonicalColumn("return_id", StringType(), required=True),
            CanonicalColumn("order_item_id", StringType(), required=True),
            CanonicalColumn("return_date", DateType(), required=True),
            CanonicalColumn("refund_amount", DecimalType(18, 2), required=True),
            CanonicalColumn("reason", StringType(), required=False, allow_missing_as_null=True),
        ),
    ),
}


def get_canonical_contract(dataset: str) -> CanonicalDatasetContract:
    """Return canonical contract for dataset, or a generic pass-through contract."""
    return CANONICAL_CONTRACTS.get(
        dataset,
        CanonicalDatasetContract(dataset=dataset, columns=(), allow_unknown_columns=True),
    )


class SchemaResolutionError(RuntimeError):
    """Raised when physical schema violates required canonical or registry constraints."""


@dataclass
class ResolvedSchemaResult:
    """Result of resolving a physical Bronze DataFrame into canonical Silver form."""

    df: DataFrame
    contract: CanonicalDatasetContract
    evolution_report: SchemaEvolutionReport
    preserved_extra_columns: List[str] = field(default_factory=list)
    filled_optional_columns: List[str] = field(default_factory=list)


def resolve_to_canonical_schema(
    df: DataFrame,
    dataset: str,
    evolution_report: SchemaEvolutionReport,
    contract: Optional[CanonicalDatasetContract] = None,
) -> ResolvedSchemaResult:
    """Align a physical Bronze DataFrame with its canonical Silver contract without dropping unknowns."""
    if evolution_report.status == "INCOMPATIBLE":
        raise SchemaResolutionError(
            f"Incompatible physical schema for dataset '{dataset}': "
            f"{evolution_report.error_message}"
        )

    active_contract = contract or get_canonical_contract(dataset)
    physical_fields = {f.name: f for f in df.schema.fields}

    # Ensure required Bronze lineage columns exist
    missing_lineage = [c for c in BRONZE_LINEAGE_COLUMNS if c not in physical_fields]
    if missing_lineage:
        raise SchemaResolutionError(
            f"Bronze DataFrame for '{dataset}' is missing lineage columns: {missing_lineage}"
        )

    select_exprs = []
    canonical_names = set()
    filled_optional: List[str] = []

    for col_spec in active_contract.columns:
        canonical_names.add(col_spec.name)
        if col_spec.name in physical_fields:
            phys_sql = spark_datatype_to_sql(physical_fields[col_spec.name].dataType)
            target_sql = spark_datatype_to_sql(col_spec.data_type)
            if not is_type_evolution_compatible(phys_sql, target_sql) and phys_sql != target_sql:
                # Bronze lands text formats as text, so VARCHAR -> DATE/BIGINT/DECIMAL is the normal
                # path; values that fail the cast are handled by Silver quality rules.
                if not (
                    phys_sql == "VARCHAR"
                    and (target_sql in {"VARCHAR", "DATE", "BIGINT"} or target_sql.startswith("DECIMAL"))
                ) and not (
                    phys_sql in {"BIGINT", "INTEGER", "DOUBLE", "FLOAT"}
                    and target_sql.startswith("DECIMAL")
                ):
                    raise SchemaResolutionError(
                        f"Cannot safely map column '{col_spec.name}' from physical type "
                        f"'{phys_sql}' to canonical '{target_sql}'"
                    )
            select_exprs.append(F.col(col_spec.name).cast(col_spec.data_type).alias(col_spec.name))
        elif col_spec.required:
            raise SchemaResolutionError(
                f"Required canonical column '{col_spec.name}' missing from physical schema "
                f"for dataset '{dataset}'"
            )
        elif col_spec.allow_missing_as_null:
            filled_optional.append(col_spec.name)
            select_exprs.append(F.lit(None).cast(col_spec.data_type).alias(col_spec.name))
        else:
            raise SchemaResolutionError(
                f"Optional canonical column '{col_spec.name}' missing and allow_missing_as_null=False"
            )

    # Preserve unknown / additive evolved columns (never silently drop source columns)
    preserved_extra: List[str] = []
    lineage_set = set(BRONZE_LINEAGE_COLUMNS)
    for field in df.schema.fields:
        if field.name.startswith("_atlas_"):
            select_exprs.append(F.col(field.name))
            continue
        if field.name not in canonical_names and field.name not in lineage_set:
            if not active_contract.allow_unknown_columns:
                raise SchemaResolutionError(
                    f"Unknown column '{field.name}' disallowed by contract for '{dataset}'"
                )
            preserved_extra.append(field.name)
            select_exprs.append(F.col(field.name))

    # Preserve Bronze lineage columns cleanly
    select_exprs.extend(
        [
            F.col("tenant_id").cast(StringType()).alias("tenant_id"),
            F.col("dataset").cast(StringType()).alias("dataset"),
            F.col("source_file").cast(StringType()).alias("source_file"),
            F.col("ingested_at").cast(TimestampType()).alias("ingested_at"),
        ]
    )

    resolved_df = df.select(*select_exprs)
    return ResolvedSchemaResult(
        df=resolved_df,
        contract=active_contract,
        evolution_report=evolution_report,
        preserved_extra_columns=preserved_extra,
        filled_optional_columns=filled_optional,
    )
