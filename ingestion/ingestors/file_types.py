"""File types the platform accepts, and a cheap content check, without importing any heavy library.

The upload API (a small service) and the ingestion gate (``landing.py``) must agree on what a
supported file is. ``landing.gate_check`` still does the deep checks (zip bombs, encodings, ...).
"""

from __future__ import annotations

from typing import Optional

TEXT_EXTENSIONS = {".csv", ".tsv", ".txt"}
EXCEL_EXTENSIONS = {".xlsx", ".xlsm"}
JSON_EXTENSIONS = {".json", ".jsonl", ".ndjson"}
PARQUET_EXTENSIONS = {".parquet"}
SUPPORTED_EXTENSIONS = TEXT_EXTENSIONS | EXCEL_EXTENSIONS | JSON_EXTENSIONS | PARQUET_EXTENSIONS
ARCHIVE_EXTENSIONS = {".zip", ".gz", ".tar", ".7z", ".rar"}

CONTENT_TYPES = {
    ".csv": "text/csv",
    ".tsv": "text/tab-separated-values",
    ".txt": "text/plain",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".xlsm": "application/vnd.ms-excel.sheet.macroEnabled.12",
    ".json": "application/json",
    ".jsonl": "application/x-ndjson",
    ".ndjson": "application/x-ndjson",
    ".parquet": "application/vnd.apache.parquet",
}


def unsupported_reason(suffix: str) -> Optional[str]:
    """Why a file extension is refused, or None when it is accepted."""
    suffix = suffix.lower()
    if suffix in ARCHIVE_EXTENSIONS:
        return "archives are not supported yet; upload the extracted files"
    if suffix not in SUPPORTED_EXTENSIONS:
        return f"unsupported file type '{suffix or '(none)'}'"
    return None


def head_problem(suffix: str, head: bytes) -> Optional[str]:
    """Reason the first bytes of a file contradict its extension, or None. Not a substitute for the gate."""
    suffix = suffix.lower()
    if not head:
        return "file is empty"
    if suffix in EXCEL_EXTENSIONS:
        return None if head.startswith(b"PK") else "file has an Excel extension but is not an .xlsx workbook"
    if suffix in PARQUET_EXTENSIONS:
        return None if head[:4] == b"PAR1" else "file has a .parquet extension but is not a Parquet file"
    if head.startswith(b"PK") or head.startswith(b"\x7fELF") or head.startswith(b"MZ"):
        return "file content is binary, not text"
    return None
