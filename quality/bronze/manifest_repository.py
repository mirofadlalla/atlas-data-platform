"""PostgreSQL repository for ingestion metadata, schemas, and validation reports."""

from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import os
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import psycopg

from quality.bronze.config import ValidationConfig
from quality.bronze.validation_report import ValidationReport


@dataclass(frozen=True)
class IngestionRunRecord:
    """Metadata header for a single ingestion run."""

    run_id: str
    dag_id: Optional[str]
    status: str
    expected_file_count: int
    started_at: Optional[datetime]
    finished_at: Optional[datetime]
    error_summary: Optional[str]


@dataclass(frozen=True)
class ExpectedFileRecord:
    """Expected Bronze file derived from ingestion_run_files + ingestion_manifest."""

    run_file_id: int
    manifest_id: Optional[int]
    tenant_id: str
    dataset: str
    source_file: str
    checksum: str
    outcome: str  # SUCCESS | FAILED | SKIPPED
    manifest_status: Optional[str]
    s3_key: Optional[str]
    row_count: Optional[int]
    file_size_bytes: Optional[int]
    parquet_checksum: Optional[str]
    error_message: Optional[str]


@dataclass(frozen=True)
class RegisteredSchema:
    """Active registered schema for a (tenant_id, dataset) pair."""

    id: int
    tenant_id: str
    dataset: str
    schema_version: int
    schema_hash: str
    columns: List[Dict[str, str]]
    required_columns: List[str]


def compute_schema_hash(columns: Sequence[Dict[str, str]]) -> str:
    """Compute deterministic SHA-256 hash for a canonical column definition list.
    نعرف إذا كان شكل الـ Schema اتغير، ونقدر نقارن نسختين بسهولة."""
    canonical = [
        {"name": str(col["name"]), "type": str(col["type"]).upper()}
        for col in columns
    ]
    payload = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


class ManifestRepository:
    """Batched PostgreSQL access layer for Bronze validation."""

    def __init__(
        self,
        config: Optional[ValidationConfig] = None,
        connection_factory: Optional[Callable[[], psycopg.Connection]] = None,
    ):
        self.config = config or ValidationConfig.from_env()
        self._connection_factory = connection_factory

    def get_connection(self) -> psycopg.Connection:
        if self._connection_factory is not None:
            return self._connection_factory()
        return psycopg.connect(
            host=self.config.postgres_host,
            port=self.config.postgres_port,
            dbname=self.config.postgres_db,
            user=self.config.postgres_user,
            password=os.environ["POSTGRES_PASSWORD"],
        )

    def get_latest_run_id(self) -> Optional[str]:
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT run_id
                    FROM ingestion_runs
                    ORDER BY started_at DESC
                    LIMIT 1
                    """
                )
                row = cur.fetchone()
        return row[0] if row else None

    def get_ingestion_run(self, run_id: str) -> Optional[IngestionRunRecord]: # يجيب تفاصيل Run معينة باستخدام run_id.
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        run_id,
                        dag_id,
                        status,
                        expected_file_count,
                        started_at,
                        finished_at,
                        error_summary
                    FROM ingestion_runs
                    WHERE run_id = %s
                    """,
                    (run_id,),
                )
                row = cur.fetchone()
        if not row:
            return None
        return IngestionRunRecord(*row)

    def get_expected_files_for_run(self, run_id: str) -> List[ExpectedFileRecord]: # يجيب الملفات التابعة للـ Run ويربط
    '''
    - get_expected_files_for_run(): يجيب الملفات التابعة للـ 
        Run ويربط ingestion_run_files مع ingestion_manifest للحصول على تفاصيل كل ملف.
    '''
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        rf.id,
                        rf.manifest_id,
                        rf.tenant_id,
                        rf.dataset,
                        rf.source_file,
                        rf.checksum,
                        rf.outcome,
                        m.status,
                        m.s3_key,
                        m.row_count,
                        m.file_size_bytes,
                        m.parquet_checksum,
                        COALESCE(rf.error_message, m.error_message)
                    FROM ingestion_run_files rf
                    LEFT JOIN ingestion_manifest m ON m.id = rf.manifest_id
                    WHERE rf.run_id = %s
                    ORDER BY rf.tenant_id, rf.dataset, rf.id
                    """,
                    (run_id,),
                )
                rows = cur.fetchall()
        return [ExpectedFileRecord(*row) for row in rows]

    def find_duplicate_manifest_s3_keys(
        self, s3_keys: Iterable[str]
    ) -> Dict[str, List[int]]:
        """Return manifest IDs for any s3_key registered more than once in ingestion_manifest."""
        keys = sorted({k for k in s3_keys if k})
        if not keys:
            return {}
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT s3_key, ARRAY_AGG(id ORDER BY id)
                    FROM ingestion_manifest
                    WHERE s3_key = ANY(%s)
                    GROUP BY s3_key
                    HAVING COUNT(*) > 1
                    """,
                    (keys,),
                )
                rows = cur.fetchall()
        return {row[0]: list(row[1]) for row in rows}

    def get_known_s3_keys_for_prefixes(self, prefixes: Iterable[str]) -> Set[str]:
        """Fetch all SUCCESS manifest s3_keys matching any of the given S3 prefixes."""
        prefix_list = sorted({p for p in prefixes if p})
        if not prefix_list:
            return set()
        like_patterns = [f"{prefix}%" for prefix in prefix_list]
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT s3_key
                    FROM ingestion_manifest
                    WHERE status = 'SUCCESS'
                      AND s3_key IS NOT NULL
                      AND s3_key LIKE ANY(%s)
                    """,
                    (like_patterns,),
                )
                rows = cur.fetchall()
        return {row[0] for row in rows}

    # Schema Operations
    def get_active_schemas(
        self, pairs: Iterable[Tuple[str, str]]
    ) -> Dict[Tuple[str, str], RegisteredSchema]:
        """Batch-fetch active schemas for a collection of (tenant_id, dataset) pairs."""
        unique_pairs = sorted(set(pairs))
        if not unique_pairs:
            return {}
        tenants = sorted({t for t, _ in unique_pairs})
        datasets = sorted({d for _, d in unique_pairs})
        pair_set = set(unique_pairs)
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        id,
                        tenant_id,
                        dataset,
                        schema_version,
                        schema_hash,
                        columns_json,
                        required_columns
                    FROM dataset_schemas
                    WHERE is_active = TRUE
                      AND tenant_id = ANY(%s)
                      AND dataset = ANY(%s)
                    ORDER BY tenant_id, dataset, schema_version DESC
                    """,
                    (tenants, datasets),
                )
                rows = cur.fetchall()

        schemas: Dict[Tuple[str, str], RegisteredSchema] = {}
        for row in rows:
            key = (row[1], row[2])
            if key in pair_set and key not in schemas:
                schemas[key] = RegisteredSchema(
                    id=row[0],
                    tenant_id=row[1],
                    dataset=row[2],
                    schema_version=row[3],
                    schema_hash=row[4],
                    columns=list(row[5] or []),
                    required_columns=list(row[6] or []),
                )
        return schemas

    def register_schema_version(
        self,
        tenant_id: str,
        dataset: str,
        columns: Sequence[Dict[str, str]],
        required_columns: Optional[Sequence[str]] = None,
    ) -> RegisteredSchema:
        """Register a new active schema version for (tenant_id, dataset)."""
        col_list = [
            {"name": str(c["name"]), "type": str(c["type"])} for c in columns
        ]
        schema_hash = compute_schema_hash(col_list)
        req_cols = list(required_columns or [])

        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, schema_version, schema_hash, columns_json, required_columns
                    FROM dataset_schemas
                    WHERE tenant_id = %s AND dataset = %s AND is_active = TRUE
                    ORDER BY schema_version DESC
                    LIMIT 1
                    """,
                    (tenant_id, dataset),
                )
                existing = cur.fetchone()
                if existing and existing[2] == schema_hash:
                    return RegisteredSchema(
                        id=existing[0],
                        tenant_id=tenant_id,
                        dataset=dataset,
                        schema_version=existing[1],
                        schema_hash=existing[2],
                        columns=list(existing[3] or []),
                        required_columns=list(existing[4] or []),
                    )

                cur.execute(
                    """
                    SELECT COALESCE(MAX(schema_version), 0) + 1
                    FROM dataset_schemas
                    WHERE tenant_id = %s AND dataset = %s
                    """,
                    (tenant_id, dataset),
                )
                next_version = cur.fetchone()[0]

                cur.execute(
                    """
                    UPDATE dataset_schemas
                    SET is_active = FALSE
                    WHERE tenant_id = %s AND dataset = %s AND is_active = TRUE
                    """,
                    (tenant_id, dataset),
                )

                if not req_cols and existing:
                    req_cols = list(existing[4] or [])

                cur.execute(
                    """
                    INSERT INTO dataset_schemas (
                        tenant_id,
                        dataset,
                        schema_version,
                        schema_hash,
                        columns_json,
                        required_columns,
                        is_active
                    )
                    VALUES (%s, %s, %s, %s, %s::jsonb, %s::jsonb, TRUE)
                    RETURNING id
                    """,
                    (
                        tenant_id,
                        dataset,
                        next_version,
                        schema_hash,
                        json.dumps(col_list),
                        json.dumps(req_cols),
                    ),
                )
                schema_id = cur.fetchone()[0]

        return RegisteredSchema(
            id=schema_id,
            tenant_id=tenant_id,
            dataset=dataset,
            schema_version=next_version,
            schema_hash=schema_hash,
            columns=col_list,
            required_columns=req_cols,
        )

    def save_validation_report(
        self,
        report: ValidationReport,
        attempt_number: int = 1,
    ) -> str:
        """Persist ValidationReport to validation_runs and validation_results idempotently.
        دي المسؤولة عن حفظ نتائج الفحص في PostgreSQL:
            1. تجمع ملخص النتائج في JSON.
            2. تحفظ النتيجة العامة في validation_runs.
            3. لو نفس الـ Run ونفس الـ Attempt اتسجلوا قبل كده، تعمل Update بدل تكرار السجل.
            4. تمسح نتائج الملفات القديمة لنفس Validation Run.
            5. تحفظ نتيجة كل ملف في validation_results.
            """
        summary_payload = {
            "missing_files": report.missing_files,
            "unexpected_files": report.unexpected_files,
            "duplicate_registrations": report.duplicate_registrations,
            "rows_by_tenant": report.rows_by_tenant,
            "rows_by_dataset": report.rows_by_dataset,
            "run_failed_checks": [c.to_dict() for c in report.failed_checks],
            "schema_validation_results": report.schema_validation_results,
        }

        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO validation_runs (
                        validation_run_id,
                        run_id,
                        attempt_number,
                        status,
                        expected_files,
                        actual_files,
                        validated_files,
                        missing_files_count,
                        unexpected_files_count,
                        duplicate_registrations_count,
                        total_rows,
                        failed_checks_count,
                        summary_json,
                        started_at,
                        finished_at
                    )
                    VALUES (
                        %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s::jsonb, %s::timestamptz, %s::timestamptz
                    )
                    ON CONFLICT (run_id, attempt_number)
                    DO UPDATE SET
                        status = EXCLUDED.status,
                        expected_files = EXCLUDED.expected_files,
                        actual_files = EXCLUDED.actual_files,
                        validated_files = EXCLUDED.validated_files,
                        missing_files_count = EXCLUDED.missing_files_count,
                        unexpected_files_count = EXCLUDED.unexpected_files_count,
                        duplicate_registrations_count = EXCLUDED.duplicate_registrations_count,
                        total_rows = EXCLUDED.total_rows,
                        failed_checks_count = EXCLUDED.failed_checks_count,
                        summary_json = EXCLUDED.summary_json,
                        started_at = EXCLUDED.started_at,
                        finished_at = EXCLUDED.finished_at
                    RETURNING validation_run_id::text
                    """,
                    (
                        report.validation_run_id,
                        report.run_id,
                        attempt_number,
                        report.status,
                        report.expected_files,
                        report.actual_files,
                        report.validated_files,
                        len(report.missing_files),
                        len(report.unexpected_files),
                        len(report.duplicate_registrations),
                        report.total_rows,
                        report.failed_checks_count,
                        json.dumps(summary_payload, default=str),
                        report.started_at,
                        report.finished_at,
                    ),
                )
                persisted_id = cur.fetchone()[0]

                cur.execute(
                    "DELETE FROM validation_results WHERE validation_run_id = %s::uuid",
                    (persisted_id,),
                )

                if report.file_results:
                    rows_to_insert = [
                        (
                            persisted_id,
                            fr.manifest_id,
                            fr.tenant_id,
                            fr.dataset,
                            fr.s3_key,
                            fr.status,
                            fr.actual_row_count,
                            fr.expected_row_count,
                            fr.schema_result.status if fr.schema_result else "SKIPPED",
                            json.dumps(
                                [c.to_dict() for c in fr.failed_checks], default=str
                            ),
                            fr.validated_at,
                        )
                        for fr in report.file_results
                    ]
                    cur.executemany(
                        """
                        INSERT INTO validation_results (
                            validation_run_id,
                            manifest_id,
                            tenant_id,
                            dataset,
                            s3_key,
                            status,
                            actual_row_count,
                            expected_row_count,
                            schema_status,
                            failed_checks,
                            validated_at
                        )
                        VALUES (
                            %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s,
                            %s::jsonb, %s::timestamptz
                        )
                        """,
                        rows_to_insert,
                    )

        return persisted_id

    def get_latest_validation_status(self, run_id: str) -> Optional[Dict[str, Any]]:
        """Fetch latest persisted validation run summary for an ingestion run_id."""
        with self.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        validation_run_id::text,
                        status,
                        attempt_number,
                        expected_files,
                        actual_files,
                        missing_files_count,
                        unexpected_files_count,
                        failed_checks_count,
                        total_rows,
                        finished_at
                    FROM validation_runs
                    WHERE run_id = %s
                    ORDER BY attempt_number DESC, finished_at DESC
                    LIMIT 1
                    """,
                    (run_id,),
                )
                row = cur.fetchone()
        if not row:
            return None
        return {
            "validation_run_id": row[0],
            "status": row[1],
            "attempt_number": row[2],
            "expected_files": row[3],
            "actual_files": row[4],
            "missing_files_count": row[5],
            "unexpected_files_count": row[6],
            "failed_checks_count": row[7],
            "total_rows": row[8],
            "finished_at": row[9].isoformat() if row[9] else None,
        }
