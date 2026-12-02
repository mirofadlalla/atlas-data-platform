"""Metadata-driven Bronze validation package."""

from quality.bronze.config import DatasetQualityPolicy, ValidationConfig
from quality.bronze.validation_engine import ValidationEngine, validate_ingestion
from quality.bronze.validation_report import (
    CheckFailure,
    FileValidationResult,
    SchemaComparisonResult,
    ValidationReport,
)

__all__ = [
    "CheckFailure",
    "DatasetQualityPolicy",
    "FileValidationResult",
    "SchemaComparisonResult",
    "ValidationConfig",
    "ValidationEngine",
    "ValidationReport",
    "validate_ingestion",
]
