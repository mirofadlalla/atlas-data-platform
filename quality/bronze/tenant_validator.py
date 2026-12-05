"""Tenant isolation and dataset/partition consistency validators.
الملف ده مسؤول عن Tenant Isolation & Dataset Consistency Validation.
وده من أهم الملفات في الـ Bronze Validation؛ لأنه بيتأكد إن كل 
Parquet file تابع للـ Tenant والـ Dataset الصحيحين، سواء في مسار التخزين على MinIO أو داخل البيانات نفسها.
بمعنى: مش كفاية إن الملف سليم تقنيًا؛ لازم كمان نتأكد إنه مش بيحتوي بيانات Tenant تاني.
"""

from typing import Dict, List

from quality.bronze.parquet_validator import ParquetInspectionResult
from quality.bronze.validation_report import CheckFailure


def parse_bronze_partitions(s3_key: str) -> Dict[str, str]:
    """Extract Hive-style key=value partition tokens from a Bronze S3 object key."""
    parts = [part for part in s3_key.split("/") if part]
    partitions: Dict[str, str] = {}
    # Skip filename (last segment) and top-level prefix segments without '='
    for segment in parts[:-1]:
        if "=" in segment:
            key, val = segment.split("=", 1)
            if key and val:
                partitions[key] = val
    return partitions


def validate_tenant_and_dataset(
    expected_tenant: str,
    expected_dataset: str,
    s3_key: str,
    inspection: ParquetInspectionResult,
) -> List[CheckFailure]:
    """Validate partition consistency and strict tenant/dataset isolation against manifest."""
    failures: List[CheckFailure] = []

    partitions = parse_bronze_partitions(s3_key)
    path_tenant = partitions.get("tenant_id")
    path_dataset = partitions.get("dataset")

    if not path_tenant or not path_dataset:
        failures.append(
            CheckFailure(
                check_name="MALFORMED_PARTITION_PATH",
                message=(
                    f"S3 key '{s3_key}' is missing required tenant_id/dataset partition segments"
                ),
                details={"s3_key": s3_key, "parsed_partitions": partitions},
            )
        )
    else:
        if path_tenant != expected_tenant:
            failures.append(
                CheckFailure(
                    check_name="PARTITION_TENANT_MISMATCH",
                    message=(
                        f"Partition tenant_id='{path_tenant}' does not match "
                        f"manifest tenant_id='{expected_tenant}'"
                    ),
                    details={
                        "partition_tenant": path_tenant,
                        "expected_tenant": expected_tenant,
                    },
                )
            )
        if path_dataset != expected_dataset:
            failures.append(
                CheckFailure(
                    check_name="PARTITION_DATASET_MISMATCH",
                    message=(
                        f"Partition dataset='{path_dataset}' does not match "
                        f"manifest dataset='{expected_dataset}'"
                    ),
                    details={
                        "partition_dataset": path_dataset,
                        "expected_dataset": expected_dataset,
                    },
                )
            )
    # لو الملف مش قابل للقراءة أو فاضي، الدالة بترجع أخطاء الـ path اللي اكتشفتها فقط.
    if not inspection.readable or inspection.row_count == 0:
        return failures

    if inspection.tenant_distinct_count is None:
        failures.append(
            CheckFailure(
                check_name="MISSING_TENANT_COLUMN",
                message="Parquet file is missing required 'tenant_id' column",
            )
        )
    else:
        if inspection.tenant_null_count > 0:
            failures.append(
                CheckFailure(
                    check_name="TENANT_NULL_VALUES", # فيه Tenant IDs فارغة
                    message=(
                        f"Found {inspection.tenant_null_count} row(s) with null/empty tenant_id"
                    ),
                )
            )
        if inspection.tenant_distinct_count > 1:
            failures.append(
                CheckFailure(
                    check_name="CROSS_TENANT_CONTAMINATION", # الملف يحتوي أكثر من Tenantس
                    message=(
                        f"Multiple tenant_id values ({inspection.tenant_distinct_count}) "
                        f"detected inside file '{s3_key}' (min={inspection.min_tenant_id}, "
                        f"max={inspection.max_tenant_id})"
                    ),
                    details={
                        "expected_tenant": expected_tenant,
                        "min_tenant_id": inspection.min_tenant_id,
                        "max_tenant_id": inspection.max_tenant_id,
                        "tenant_distinct_count": inspection.tenant_distinct_count,
                    },
                )
            )
        elif inspection.min_tenant_id != expected_tenant:
            failures.append(
                CheckFailure(
                    check_name="TENANT_MISMATCH", # Tenant واحد لكنه مختلف عن Manifest
                    message=(
                        f"File tenant_id='{inspection.min_tenant_id}' does not match "
                        f"trusted manifest tenant_id='{expected_tenant}'"
                    ),
                    details={
                        "expected_tenant": expected_tenant,
                        "actual_tenant": inspection.min_tenant_id,
                    },
                )
            )

    if inspection.dataset_distinct_count is None:
        failures.append(
            CheckFailure(
                check_name="MISSING_DATASET_COLUMN",
                message="Parquet file is missing required 'dataset' column",
            )
        )
    else:
        if inspection.dataset_null_count > 0:
            failures.append(
                CheckFailure(
                    check_name="DATASET_NULL_VALUES",
                    message=(
                        f"Found {inspection.dataset_null_count} row(s) with null/empty dataset"
                    ),
                )
            )
        if inspection.dataset_distinct_count > 1:
            failures.append(
                CheckFailure(
                    check_name="DATASET_CONTAMINATION",
                    message=(
                        f"Multiple dataset values ({inspection.dataset_distinct_count}) "
                        f"detected inside file '{s3_key}' (min={inspection.min_dataset}, "
                        f"max={inspection.max_dataset})"
                    ),
                    details={
                        "expected_dataset": expected_dataset,
                        "min_dataset": inspection.min_dataset,
                        "max_dataset": inspection.max_dataset,
                    },
                )
            )
        elif inspection.min_dataset != expected_dataset:
            failures.append(
                CheckFailure(
                    check_name="DATASET_MISMATCH",
                    message=(
                        f"File dataset='{inspection.min_dataset}' does not match "
                        f"trusted manifest dataset='{expected_dataset}'"
                    ),
                    details={
                        "expected_dataset": expected_dataset,
                        "actual_dataset": inspection.min_dataset,
                    },
                )
            )

    return failures
