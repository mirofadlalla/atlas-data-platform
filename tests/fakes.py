"""Lightweight synthetic fakes and Parquet builders for Bronze validation tests."""

from collections import defaultdict
from datetime import datetime, timezone
import hashlib
from pathlib import Path
import shutil
import tempfile
import unittest
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import duckdb

from quality.bronze.config import ValidationConfig
from quality.bronze.manifest_repository import (
    ExpectedFileRecord,
    IngestionRunRecord,
    RegisteredSchema,
    compute_schema_hash,
)
from quality.bronze.s3_storage import S3ObjectInfo, S3Storage, sha256_file
from quality.bronze.validation_report import ValidationReport


def write_parquet_from_sql(path: Path, select_sql: str) -> Tuple[int, int, str]:
    """Generate a real Parquet file via DuckDB and return (row_count, size_bytes, sha256)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        out_sql = "'" + str(path).replace("'", "''") + "'"
        con.execute(f"COPY ({select_sql}) TO {out_sql} (FORMAT PARQUET, COMPRESSION ZSTD)")
        row_count = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [str(path)],
        ).fetchone()[0]
    return int(row_count), path.stat().st_size, sha256_file(path)


class InMemoryManifestRepository:
    """In-memory ManifestRepository double matching PostgreSQL repository semantics."""

    def __init__(self):
        self.runs: Dict[str, IngestionRunRecord] = {}
        self.run_files: Dict[str, List[ExpectedFileRecord]] = defaultdict(list)
        self.manifest_s3_keys: Dict[str, List[int]] = defaultdict(list)
        self.known_success_keys: Set[str] = set()
        self.schemas: Dict[Tuple[str, str], RegisteredSchema] = {}
        self.validation_runs: Dict[Tuple[str, int], Dict[str, Any]] = {}
        self.validation_results: Dict[str, List[Dict[str, Any]]] = {}
        self._next_run_file_id = 1
        self._next_manifest_id = 1
        self._next_schema_id = 1

    def add_run(self, run_id: str, status: str = "SUCCESS", expected_file_count: int = 0):
        self.runs[run_id] = IngestionRunRecord(
            run_id=run_id,
            dag_id="atlas_bronze_pipeline",
            status=status,
            expected_file_count=expected_file_count,
            started_at=datetime.now(timezone.utc),
            finished_at=datetime.now(timezone.utc),
            error_summary=None,
        )

    def add_expected_file(
        self,
        run_id: str,
        tenant_id: str,
        dataset: str,
        source_file: str,
        checksum: str,
        outcome: str = "SUCCESS",
        manifest_status: str = "SUCCESS",
        s3_key: Optional[str] = None,
        row_count: Optional[int] = None,
        file_size_bytes: Optional[int] = None,
        parquet_checksum: Optional[str] = None,
        error_message: Optional[str] = None,
        manifest_id: Optional[int] = None,
    ) -> ExpectedFileRecord:
        assigned_manifest_id = manifest_id or self._next_manifest_id
        if manifest_id is None:
            self._next_manifest_id += 1
        rec = ExpectedFileRecord(
            run_file_id=self._next_run_file_id,
            manifest_id=assigned_manifest_id,
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=source_file,
            checksum=checksum,
            outcome=outcome,
            manifest_status=manifest_status,
            s3_key=s3_key,
            row_count=row_count,
            file_size_bytes=file_size_bytes,
            parquet_checksum=parquet_checksum,
            error_message=error_message,
        )
        self._next_run_file_id += 1
        self.run_files[run_id].append(rec)
        if s3_key:
            self.manifest_s3_keys[s3_key].append(assigned_manifest_id)
            if manifest_status == "SUCCESS":
                self.known_success_keys.add(s3_key)
        return rec

    def get_ingestion_run(self, run_id: str) -> Optional[IngestionRunRecord]:
        return self.runs.get(run_id)

    def get_expected_files_for_run(self, run_id: str) -> List[ExpectedFileRecord]:
        return list(self.run_files.get(run_id, []))

    def find_duplicate_manifest_s3_keys(self, s3_keys: Iterable[str]) -> Dict[str, List[int]]:
        keys = set(s3_keys)
        return {
            key: ids
            for key, ids in self.manifest_s3_keys.items()
            if key in keys and len(ids) > 1
        }

    def get_known_s3_keys_for_prefixes(self, prefixes: Iterable[str]) -> Set[str]:
        prefix_list = [p for p in prefixes if p]
        return {
            key
            for key in self.known_success_keys
            if any(key.startswith(p) for p in prefix_list)
        }

    def get_active_schemas(
        self, pairs: Iterable[Tuple[str, str]]
    ) -> Dict[Tuple[str, str], RegisteredSchema]:
        pair_set = set(pairs)
        return {k: v for k, v in self.schemas.items() if k in pair_set}

    def register_schema_version(
        self,
        tenant_id: str,
        dataset: str,
        columns: Sequence[Dict[str, str]],
        required_columns: Optional[Sequence[str]] = None,
    ) -> RegisteredSchema:
        col_list = [{"name": str(c["name"]), "type": str(c["type"])} for c in columns]
        schema_hash = compute_schema_hash(col_list)
        existing = self.schemas.get((tenant_id, dataset))
        if existing and existing.schema_hash == schema_hash:
            return existing
        next_version = (existing.schema_version + 1) if existing else 1
        req_cols = list(required_columns or (existing.required_columns if existing else []))
        schema = RegisteredSchema(
            id=self._next_schema_id,
            tenant_id=tenant_id,
            dataset=dataset,
            schema_version=next_version,
            schema_hash=schema_hash,
            columns=col_list,
            required_columns=req_cols,
        )
        self._next_schema_id += 1
        self.schemas[(tenant_id, dataset)] = schema
        return schema

    def save_validation_report(self, report: ValidationReport, attempt_number: int = 1) -> str:
        existing = self.validation_runs.get((report.run_id, attempt_number))
        persisted_id = existing["validation_run_id"] if existing else report.validation_run_id
        self.validation_runs[(report.run_id, attempt_number)] = {
            "validation_run_id": persisted_id,
            "run_id": report.run_id,
            "attempt_number": attempt_number,
            "status": report.status,
            "expected_files": report.expected_files,
            "actual_files": report.actual_files,
            "missing_files_count": len(report.missing_files),
            "unexpected_files_count": len(report.unexpected_files),
            "failed_checks_count": report.failed_checks_count,
            "total_rows": report.total_rows,
        }
        self.validation_results[persisted_id] = [fr.to_dict() for fr in report.file_results]
        return persisted_id

    def get_latest_validation_status(self, run_id: str) -> Optional[Dict[str, Any]]:
        matches = [v for (r_id, _), v in self.validation_runs.items() if r_id == run_id]
        if not matches:
            return None
        matches.sort(key=lambda item: item["attempt_number"], reverse=True)
        return matches[0]


class LocalFakeS3Storage(S3Storage):
    """Local filesystem-backed S3Storage double supporting prefix listing and downloads."""

    def __init__(self, store_root: Path, config: Optional[ValidationConfig] = None):
        super().__init__(config=config or ValidationConfig(max_workers=2))
        self.store_root = store_root
        self.objects: Dict[str, Path] = {}

    def put_file(self, s3_key: str, source_path: Path) -> S3ObjectInfo:
        dest = self.store_root / s3_key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, dest)
        self.objects[s3_key] = dest
        return S3ObjectInfo(key=s3_key, size=dest.stat().st_size, etag=sha256_file(dest))

    def put_bytes(self, s3_key: str, content: bytes) -> S3ObjectInfo:
        dest = self.store_root / s3_key
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(content)
        self.objects[s3_key] = dest
        return S3ObjectInfo(key=s3_key, size=len(content), etag="fake")

    def list_objects(self, prefixes: Iterable[str]) -> Dict[str, S3ObjectInfo]:
        prefix_list = sorted({p for p in prefixes if p})
        found: Dict[str, S3ObjectInfo] = {}
        for key, path in self.objects.items():
            if path.exists() and any(key.startswith(p) for p in prefix_list):
                found[key] = S3ObjectInfo(key=key, size=path.stat().st_size, etag="fake")
        return found

    def download_to_temp(self, key: str, temp_root: Path) -> Path:
        src = self.objects[key]
        key_hash = hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]
        local_dir = temp_root / key_hash
        local_dir.mkdir(parents=True, exist_ok=True)
        local_path = local_dir / (Path(key).name or "object.parquet")
        shutil.copy2(src, local_path)
        return local_path


class BaseBronzeValidationTestCase(unittest.TestCase):
    """Shared temp-directory, fake repo, and Parquet helper fixture."""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.staging_dir = self.tmp_dir / "staging"
        self.s3_root = self.tmp_dir / "s3"
        self.repo = InMemoryManifestRepository()
        self.config = ValidationConfig(max_workers=2)
        self.s3 = LocalFakeS3Storage(self.s3_root, config=self.config)

    def tearDown(self):
        self._tmp.cleanup()

    def create_standard_parquet(
        self,
        tenant_id: str,
        dataset: str,
        s3_key: str,
        rows: int,
        extra_cols_sql: str = "",
        override_tenant_sql: Optional[str] = None,
        override_dataset_sql: Optional[str] = None,
        source_file: str = "data.csv",
    ) -> Tuple[int, int, str]:
        local_pq = self.staging_dir / f"{tenant_id}_{dataset}_{Path(s3_key).name}"
        t_expr = override_tenant_sql or f"'{tenant_id}'"
        d_expr = override_dataset_sql or f"'{dataset}'"
        extra = f", {extra_cols_sql}" if extra_cols_sql else ""
        sql = f"""
            SELECT
                i AS record_id,
                'val_' || CAST(i AS VARCHAR) AS payload
                {extra},
                {t_expr} AS tenant_id,
                {d_expr} AS dataset,
                '{source_file}' AS source_file,
                TIMESTAMPTZ '2026-12-01 00:00:00+00' AS ingested_at
            FROM range({rows}) AS t(i)
        """
        row_count, size_bytes, pq_hash = write_parquet_from_sql(local_pq, sql)
        self.s3.put_file(s3_key, local_pq)
        return row_count, size_bytes, pq_hash
