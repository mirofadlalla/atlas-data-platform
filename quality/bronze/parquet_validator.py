"""DuckDB-based Parquet integrity, row count, and technical quality checks.
الملف ده مسؤول عن فحص سلامة وجودة ملفات Parquet باستخدام DuckDB قبل اعتبار بيانات Bronze سليمة.

بمعنى إنه بياخد ملف Parquet ويعمل عليه فحوصات زي:
- هل الملف قابل للقراءة؟
- هل عدد الصفوف مطابق للـ Manifest؟
- هل فيه NULL values في الأعمدة المطلوبة؟
- هل فيه Duplicate Keys؟
- هل الـ Metadata Columns سليمة؟
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

import duckdb

from quality.bronze.config import DatasetQualityPolicy, REQUIRED_BRONZE_METADATA_COLUMNS
from quality.bronze.validation_report import CheckFailure


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


@dataclass
class ParquetInspectionResult:
    """Result of inspecting a single Parquet file with DuckDB."""

    readable: bool
    row_count: int = 0
    columns: List[Dict[str, str]] = field(default_factory=list)
    tenant_distinct_count: Optional[int] = None
    min_tenant_id: Optional[str] = None
    max_tenant_id: Optional[str] = None
    tenant_null_count: int = 0
    dataset_distinct_count: Optional[int] = None
    min_dataset: Optional[str] = None
    max_dataset: Optional[str] = None
    dataset_null_count: int = 0
    metadata_null_counts: Dict[str, int] = field(default_factory=dict)
    required_null_counts: Dict[str, int] = field(default_factory=dict)
    duplicate_key_groups: int = 0
    error: Optional[str] = None


def inspect_parquet(
    local_path: Path,
    policy: Optional[DatasetQualityPolicy] = None,
) -> ParquetInspectionResult:
    """Inspect a local Parquet file in a single DuckDB pass without loading rows into Python.
    
    تفتح DuckDB connection.
    تستخدم DESCRIBE لاكتشاف أسماء الأعمدة وأنواعها.
    تحضر SQL Queries لحساب عدد الصفوف والإحصائيات.
    تفحص tenant_id وdataset لو موجودين.
    تفحص Metadata Columns الأساسية.
    تفحص الأعمدة المطلوبة حسب الـ Dataset Quality Policy.
    تفحص تكرار الـ Unique Keys لو فيه سياسة محددة.
    ترجع ParquetInspectionResult بكل النتائج.
    """
    try:
        with duckdb.connect() as con:
            describe_rows = con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)",
                [str(local_path)],
            ).fetchall()

            columns = [
                {"name": str(row[0]), "type": str(row[1])} for row in describe_rows
            ]
            col_names = {c["name"] for c in columns}

            select_exprs = ["COUNT(*) AS row_count"]
            column_map: List[str] = ["row_count"]

            if "tenant_id" in col_names:
                select_exprs.extend(
                    [
                        "COUNT(DISTINCT tenant_id) AS tenant_distinct_count",
                        "CAST(MIN(tenant_id) AS VARCHAR) AS min_tenant_id",
                        "CAST(MAX(tenant_id) AS VARCHAR) AS max_tenant_id",
                        (
                            "COUNT(*) FILTER (WHERE tenant_id IS NULL "
                            "OR TRIM(CAST(tenant_id AS VARCHAR)) = '') AS tenant_null_count"
                        ),
                    ]
                )
                column_map.extend(
                    [
                        "tenant_distinct_count",
                        "min_tenant_id",
                        "max_tenant_id",
                        "tenant_null_count",
                    ]
                )

            if "dataset" in col_names:
                select_exprs.extend(
                    [
                        "COUNT(DISTINCT dataset) AS dataset_distinct_count",
                        "CAST(MIN(dataset) AS VARCHAR) AS min_dataset",
                        "CAST(MAX(dataset) AS VARCHAR) AS max_dataset",
                        (
                            "COUNT(*) FILTER (WHERE dataset IS NULL "
                            "OR TRIM(CAST(dataset AS VARCHAR)) = '') AS dataset_null_count"
                        ),
                    ]
                )
                column_map.extend(
                    [
                        "dataset_distinct_count",
                        "min_dataset",
                        "max_dataset",
                        "dataset_null_count",
                    ]
                )

            for meta_col in REQUIRED_BRONZE_METADATA_COLUMNS:
                if meta_col in col_names:
                    q = _quote_ident(meta_col)
                    if meta_col == "ingested_at":
                        expr = f"COUNT(*) FILTER (WHERE {q} IS NULL)"
                    else:
                        expr = (
                            f"COUNT(*) FILTER (WHERE {q} IS NULL "
                            f"OR TRIM(CAST({q} AS VARCHAR)) = '')"
                        )
                    alias = f"meta_null__{meta_col}"
                    select_exprs.append(f"{expr} AS {_quote_ident(alias)}")
                    column_map.append(alias)

            if policy:
                for req_col in policy.required_non_null_columns:
                    if req_col in col_names:
                        q = _quote_ident(req_col)
                        alias = f"req_null__{req_col}"
                        select_exprs.append(
                            f"COUNT(*) FILTER (WHERE {q} IS NULL "
                            f"OR TRIM(CAST({q} AS VARCHAR)) = '') AS {_quote_ident(alias)}"
                        )
                        column_map.append(alias)

            sql = f"SELECT {', '.join(select_exprs)} FROM read_parquet(?)"
            stats_row = con.execute(sql, [str(local_path)]).fetchone()
            stats = dict(zip(column_map, stats_row))

            dup_groups = 0
            if policy and policy.unique_key_columns:
                if all(col in col_names for col in policy.unique_key_columns):
                    key_list = ", ".join(
                        _quote_ident(col) for col in policy.unique_key_columns
                    )
                    dup_groups = con.execute(
                        f"""
                        SELECT COUNT(*) FROM (
                            SELECT 1
                            FROM read_parquet(?)
                            GROUP BY {key_list}
                            HAVING COUNT(*) > 1
                        )
                        """,
                        [str(local_path)],
                    ).fetchone()[0]

        metadata_nulls = {
            meta_col: int(stats.get(f"meta_null__{meta_col}", 0))
            for meta_col in REQUIRED_BRONZE_METADATA_COLUMNS
            if meta_col in col_names
        }
        required_nulls = {}
        if policy:
            for req_col in policy.required_non_null_columns:
                if req_col in col_names:
                    required_nulls[req_col] = int(stats.get(f"req_null__{req_col}", 0))

        return ParquetInspectionResult(
            readable=True,
            row_count=int(stats["row_count"]),
            columns=columns,
            tenant_distinct_count=(
                int(stats["tenant_distinct_count"])
                if "tenant_distinct_count" in stats
                else None
            ),
            min_tenant_id=stats.get("min_tenant_id"),
            max_tenant_id=stats.get("max_tenant_id"),
            tenant_null_count=int(stats.get("tenant_null_count", 0)),
            dataset_distinct_count=(
                int(stats["dataset_distinct_count"])
                if "dataset_distinct_count" in stats
                else None
            ),
            min_dataset=stats.get("min_dataset"),
            max_dataset=stats.get("max_dataset"),
            dataset_null_count=int(stats.get("dataset_null_count", 0)),
            metadata_null_counts=metadata_nulls,
            required_null_counts=required_nulls,
            duplicate_key_groups=int(dup_groups),
        )
    except Exception as exc:
        return ParquetInspectionResult(readable=False, error=str(exc))


def validate_parquet_metrics(
    inspection: ParquetInspectionResult,
    expected_row_count: Optional[int],
    allow_empty: bool,
    policy: Optional[DatasetQualityPolicy] = None,
) -> List[CheckFailure]:
    """Evaluate row counts, empty-file policy, metadata nulls, and configured quality checks."""
    failures: List[CheckFailure] = []
    if not inspection.readable:
        failures.append(
            CheckFailure(
                check_name="PARQUET_READABILITY",
                message=f"Parquet file is unreadable or corrupted: {inspection.error}",
            )
        )
        return failures

    effective_allow_empty = allow_empty or (policy.allow_empty if policy else False)
    if inspection.row_count == 0 and not effective_allow_empty:
        failures.append(
            CheckFailure(
                check_name="EMPTY_DATASET",
                message="Parquet file contains 0 rows",
            )
        )

    if expected_row_count is not None and inspection.row_count != expected_row_count:
        failures.append(
            CheckFailure(
                check_name="ROW_COUNT_MISMATCH",
                message=(
                    f"Manifest row_count={expected_row_count} does not match "
                    f"actual Parquet row_count={inspection.row_count}"
                ),
                details={
                    "expected_row_count": expected_row_count,
                    "actual_row_count": inspection.row_count,
                },
            )
        )

    for meta_col, null_count in inspection.metadata_null_counts.items():
        if null_count > 0:
            failures.append(
                CheckFailure(
                    check_name="METADATA_NULL_VALUES",
                    message=(
                        f"Metadata column '{meta_col}' contains {null_count} null/empty value(s)"
                    ),
                    details={"column": meta_col, "null_count": null_count},
                )
            )

    for req_col, null_count in inspection.required_null_counts.items():
        if null_count > 0:
            failures.append(
                CheckFailure(
                    check_name="REQUIRED_COLUMN_NULLS",
                    message=(
                        f"Required column '{req_col}' contains {null_count} null/empty value(s)"
                    ),
                    details={"column": req_col, "null_count": null_count},
                )
            )

    if inspection.duplicate_key_groups > 0:
        failures.append(
            CheckFailure(
                check_name="DUPLICATE_KEYS",
                message=(
                    f"Detected {inspection.duplicate_key_groups} duplicate key group(s)"
                ),
                details={"duplicate_key_groups": inspection.duplicate_key_groups},
            )
        )

    return failures
