"""Structured validation report models for Bronze validation."""

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
from typing import Any, Dict, List, Optional


@dataclass
class CheckFailure:
    """Single failed validation check for a file or run."""

    check_name: str
    message: str
    severity: str = "ERROR"
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class SchemaComparisonResult:
    """Outcome of comparing actual Parquet schema against baseline/contract."""

    status: str  # UNCHANGED | ADDITIVE_EVOLUTION | INCOMPATIBLE | REGISTERED_NEW | SKIPPED
    added_columns: List[str] = field(default_factory=list)
    removed_columns: List[str] = field(default_factory=list)
    type_changes: List[Dict[str, str]] = field(default_factory=list)
    missing_required_columns: List[str] = field(default_factory=list)
    actual_columns: List[Dict[str, str]] = field(default_factory=list)
    schema_version: Optional[int] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class FileValidationResult:
    """Validation outcome for a single manifest-registered file."""

    manifest_id: Optional[int]
    tenant_id: str
    dataset: str
    s3_key: Optional[str]
    status: str  # PASSED | FAILED
    actual_row_count: Optional[int] = None
    expected_row_count: Optional[int] = None
    schema_result: Optional[SchemaComparisonResult] = None
    failed_checks: List[CheckFailure] = field(default_factory=list)
    validated_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def to_dict(self) -> Dict[str, Any]:
        data = {
            "manifest_id": self.manifest_id,
            "tenant_id": self.tenant_id,
            "dataset": self.dataset,
            "s3_key": self.s3_key,
            "status": self.status,
            "actual_row_count": self.actual_row_count,
            "expected_row_count": self.expected_row_count,
            "schema_status": (
                self.schema_result.status if self.schema_result else "SKIPPED"
            ),
            "schema_result": (
                self.schema_result.to_dict() if self.schema_result else None
            ),
            "failed_checks": [check.to_dict() for check in self.failed_checks],
            "validated_at": self.validated_at,
        }
        return data


@dataclass
class ValidationReport:
    """Top-level structured report produced by validate_ingestion(run_id)."""

    validation_run_id: str
    run_id: str
    status: str  # PASSED | FAILED
    expected_files: int
    actual_files: int
    validated_files: int
    missing_files: List[str] = field(default_factory=list)
    unexpected_files: List[str] = field(default_factory=list)
    duplicate_registrations: List[Dict[str, Any]] = field(default_factory=list)
    total_rows: int = 0
    rows_by_tenant: Dict[str, int] = field(default_factory=dict)
    rows_by_dataset: Dict[str, Dict[str, int]] = field(default_factory=dict)
    file_results: List[FileValidationResult] = field(default_factory=list)
    failed_checks: List[CheckFailure] = field(default_factory=list)
    schema_validation_results: List[Dict[str, Any]] = field(default_factory=list)
    started_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    finished_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    @property
    def failed_checks_count(self) -> int:
        file_failures = sum(len(fr.failed_checks) for fr in self.file_results)
        return len(self.failed_checks) + file_failures

    def to_dict(self) -> Dict[str, Any]:
        return {
            "validation_run_id": self.validation_run_id,
            "run_id": self.run_id,
            "status": self.status,
            "expected_files": self.expected_files,
            "actual_files": self.actual_files,
            "validated_files": self.validated_files,
            "missing_files": self.missing_files,
            "unexpected_files": self.unexpected_files,
            "duplicate_registrations": self.duplicate_registrations,
            "total_rows": self.total_rows,
            "rows_by_tenant": self.rows_by_tenant,
            "rows_by_dataset": self.rows_by_dataset,
            "failed_checks": [check.to_dict() for check in self.failed_checks],
            "failed_checks_count": self.failed_checks_count,
            "schema_validation_results": self.schema_validation_results,
            "file_results": [fr.to_dict() for fr in self.file_results],
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, default=str)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ValidationReport":
        file_results: List[FileValidationResult] = []
        for fr in data.get("file_results", []):
            sr_data = fr.get("schema_result")
            schema_result = SchemaComparisonResult(**sr_data) if sr_data else None
            checks = [CheckFailure(**c) for c in fr.get("failed_checks", [])]
            file_results.append(
                FileValidationResult(
                    manifest_id=fr.get("manifest_id"),
                    tenant_id=fr["tenant_id"],
                    dataset=fr["dataset"],
                    s3_key=fr.get("s3_key"),
                    status=fr["status"],
                    actual_row_count=fr.get("actual_row_count"),
                    expected_row_count=fr.get("expected_row_count"),
                    schema_result=schema_result,
                    failed_checks=checks,
                    validated_at=fr.get("validated_at", ""),
                )
            )
        run_checks = [CheckFailure(**c) for c in data.get("failed_checks", [])]
        return cls(
            validation_run_id=data["validation_run_id"],
            run_id=data["run_id"],
            status=data["status"],
            expected_files=data["expected_files"],
            actual_files=data["actual_files"],
            validated_files=data["validated_files"],
            missing_files=list(data.get("missing_files", [])),
            unexpected_files=list(data.get("unexpected_files", [])),
            duplicate_registrations=list(data.get("duplicate_registrations", [])),
            total_rows=data.get("total_rows", 0),
            rows_by_tenant=dict(data.get("rows_by_tenant", {})),
            rows_by_dataset=dict(data.get("rows_by_dataset", {})),
            file_results=file_results,
            failed_checks=run_checks,
            schema_validation_results=list(data.get("schema_validation_results", [])),
            started_at=data.get("started_at", ""),
            finished_at=data.get("finished_at", ""),
        )
