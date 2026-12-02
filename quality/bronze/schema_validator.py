"""Metadata-driven schema validation and additive schema evolution checks.
This module provides functions to compare the actual Parquet schema of a Bronze file against the registered schema for the corresponding (tenant_id, dataset) pair, as well as against universal Bronze metadata rules. It supports additive schema evolution and can detect incompatible changes such as column removals or type changes.
The main function is `validate_schema`, which takes the actual columns of a Parquet file, the registered schema (if any), and the validation configuration, and returns a `SchemaComparisonResult`
"""

from typing import Dict, List, Optional, Tuple

from quality.bronze.config import (
    DEFAULT_WIDENING_COMPATIBILITY,
    REQUIRED_BRONZE_METADATA_COLUMNS,
    ValidationConfig,
)
from quality.bronze.manifest_repository import RegisteredSchema
from quality.bronze.validation_report import CheckFailure, SchemaComparisonResult


def _normalize_type(dtype: str) -> str:
    upper = dtype.strip().upper()
    if upper == "TIMESTAMPTZ":
        return "TIMESTAMP WITH TIME ZONE"
    return upper


def _is_type_compatible(expected_type: str, actual_type: str) -> bool: # بتقارن النوع الحالي بالنوع المسجل سابقًا.
    exp = _normalize_type(expected_type)
    act = _normalize_type(actual_type)
    if exp == act:
        return True
    allowed = DEFAULT_WIDENING_COMPATIBILITY.get(exp, [])
    return act in {_normalize_type(t) for t in allowed}


def validate_schema(
    actual_columns: List[Dict[str, str]],
    registered_schema: Optional[RegisteredSchema],
    config: ValidationConfig,
) -> Tuple[SchemaComparisonResult, List[CheckFailure]]:
    """Compare actual Parquet schema against Bronze metadata rules and registered schema.
    بتستقبل:
    - actual_columns: الأعمدة وأنواعها المستخرجة فعليًا من Parquet.
    - registered_schema: آخر Schema محفوظ في PostgreSQL، أو None لو أول مرة.
    - config: إعدادات السماح بتغيير الـ Schema.
    """
    failures: List[CheckFailure] = []
    actual_map = {col["name"]: _normalize_type(col["type"]) for col in actual_columns} # {"col_name": "col_type", ...}

    # 1. Verify universal Bronze enrichment metadata columns
    missing_meta = []
    for meta_col, allowed_types in REQUIRED_BRONZE_METADATA_COLUMNS.items():
        '''
        بيتأكد إن كل Bronze file يحتوي على الأعمدة الأساسية اللي الـ ingestion process بيضيفها:
            - tenant_id
            - dataset
            - source_file
            - ingested_at
        وبيتحقق من حاجتين:
            1. هل العمود موجود؟
            2. هل نوعه واحد من الأنواع المسموح بها؟
        '''
        if meta_col not in actual_map: # لو عمود ناقص، يسجل:
            missing_meta.append(meta_col) 
        else:
            normalized_allowed = {_normalize_type(t) for t in allowed_types}
            if actual_map[meta_col] not in normalized_allowed:
                failures.append(
                    CheckFailure(
                        check_name="METADATA_COLUMN_TYPE_MISMATCH",
                        message=(
                            f"Metadata column '{meta_col}' has type '{actual_map[meta_col]}', "
                            f"expected one of {sorted(normalized_allowed)}"
                        ),
                    )
                )

    if missing_meta:
        failures.append(
            CheckFailure(
                check_name="MISSING_METADATA_COLUMNS",
                message=f"Missing required Bronze metadata columns: {missing_meta}",
                details={"missing_metadata_columns": missing_meta},
            )
        )

    # 2. If no prior schema is registered for (tenant_id, dataset), register baseline
    if registered_schema is None:
        status = "INCOMPATIBLE" if failures else "REGISTERED_NEW"
        return (
            SchemaComparisonResult(
                status=status,
                actual_columns=actual_columns,
                missing_required_columns=missing_meta,
                schema_version=1 if not failures else None,
            ),
            failures,
        )

    baseline_map = {
        col["name"]: _normalize_type(col["type"]) for col in registered_schema.columns
    }
    added = [col["name"] for col in actual_columns if col["name"] not in baseline_map] # أعمدة تم إضافتها
    removed = [name for name in baseline_map if name not in actual_map] # أعمدة تم حذفها
    missing_required = [
        name
        for name in registered_schema.required_columns
        if name not in actual_map
    ] # أعمدة مطلوبة تم حذفها

    type_changes: List[Dict[str, str]] = [] # بيسجل أي تغييرات في نوع العمود بين الـ Schema المسجل والـ Schema الحالي.
    for col_name, base_type in baseline_map.items():
        if col_name in actual_map:
            act_type = actual_map[col_name]
            if not _is_type_compatible(base_type, act_type):
                type_changes.append(
                    {
                        "column": col_name,
                        "expected_type": base_type,
                        "actual_type": act_type,
                    }
                )

    if missing_required: # لو فيه أعمدة مطلوبة مفقودة، يسجل فشل:
        failures.append(
            CheckFailure(
                check_name="MISSING_REQUIRED_COLUMNS",
                message=f"Missing required schema columns: {missing_required}",
                details={"missing_required_columns": missing_required},
            )
        )

    if removed and not config.allow_column_removal: # لو فيه أعمدة تم حذفها، وده مش مسموح، يسجل فشل:
        failures.append(
            CheckFailure(
                check_name="INCOMPATIBLE_COLUMN_REMOVAL",
                message=f"Baseline columns were removed: {removed}",
                details={"removed_columns": removed},
            )
        )

    if type_changes: # لو فيه تغييرات في نوع الأعمدة، يسجل فشل:
        failures.append(
            CheckFailure(
                check_name="INCOMPATIBLE_TYPE_CHANGE",
                message=f"Incompatible column type changes detected: {type_changes}",
                details={"type_changes": type_changes},
            )
        )

    if added and not config.allow_additive_schema_evolution: # لو فيه أعمدة جديدة، وده مش مسموح، يسجل فشل:
        failures.append(
            CheckFailure(
                check_name="DISALLOWED_SCHEMA_EVOLUTION",
                message=f"Additive schema evolution is disabled; unexpected columns: {added}",
                details={"added_columns": added},
            )
        )

    if failures: # لو فيه أي فشل، يعتبر الـ Schema غير متوافق:
        status = "INCOMPATIBLE"
        version = registered_schema.schema_version
    elif added: # لو فيه أعمدة جديدة، وده مسموح، يعتبر الـ Schema تطور بشكل متوافق:
        status = "ADDITIVE_EVOLUTION"
        version = registered_schema.schema_version + 1
    else:
        status = "UNCHANGED"
        version = registered_schema.schema_version

    return (
        SchemaComparisonResult(
            status=status,
            added_columns=added,
            removed_columns=removed,
            type_changes=type_changes,
            missing_required_columns=missing_meta + missing_required,
            actual_columns=actual_columns,
            schema_version=version,
        ),
        failures,
    )
