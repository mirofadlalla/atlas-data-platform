"""Physical-to-Canonical schema resolution and explicit casting for Silver."""

import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

from transform.silver.engine.spec import ColumnSpec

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


_SIMPLE_TYPES: Dict[str, DataType] = {
    "STRING": StringType(),
    "VARCHAR": StringType(),
    "DATE": DateType(),
    "TIMESTAMP": TimestampType(),
    "BIGINT": LongType(),
    "LONG": LongType(),
    "INTEGER": IntegerType(),
    "INT": IntegerType(),
    "DOUBLE": DoubleType(),
    "BOOLEAN": BooleanType(),
}
_DECIMAL = re.compile(r"^DECIMAL\((\d+),\s*(\d+)\)$")


def parse_sql_type(type_name: str) -> DataType:
    """Spark type for a SQL type name such as ``DECIMAL(18,2)``; unknown names are an error."""
    name = type_name.strip().upper()
    if name in _SIMPLE_TYPES:
        return _SIMPLE_TYPES[name]
    match = _DECIMAL.match(name)
    if match:
        return DecimalType(int(match.group(1)), int(match.group(2)))
    raise SchemaResolutionError(f"Unsupported column type '{type_name}' in a schema declaration")


def passthrough_contract(dataset: str) -> CanonicalDatasetContract:
    """No imposed schema: nothing is required, renamed or cast, and every column is preserved.

    This is what a dataset gets unless an approved contract or an opted-in pack says more. A
    dataset's *name* never selects a schema.
    """
    return CanonicalDatasetContract(dataset=dataset, columns=(), allow_unknown_columns=True)


def canonical_contract_from_columns(dataset: str, columns: Sequence[ColumnSpec]) -> CanonicalDatasetContract:
    """Typed schema declared by a domain pack (``DatasetSpec.columns``)."""
    return CanonicalDatasetContract(
        dataset=dataset,
        columns=tuple(
            CanonicalColumn(
                name=c.name,
                data_type=parse_sql_type(c.type),
                required=c.required,
                allow_missing_as_null=c.allow_missing_as_null,
            )
            for c in columns
        ),
        allow_unknown_columns=True,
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

    active_contract = contract or passthrough_contract(dataset)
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
