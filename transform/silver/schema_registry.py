"""Schema Registry integration and Silver PostgreSQL metadata persistence."""

from dataclasses import dataclass, field
import json
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    TimestampNTZType,
    TimestampType,
)

from quality.bronze.manifest_repository import (
    ExpectedFileRecord,
    ManifestRepository,
    RegisteredSchema,
    compute_schema_hash,
)
from transform.silver.config import SilverConfig


# Map Spark DataType / DuckDB SQL type names into canonical comparable tokens.
_TYPE_EQUIVALENCE = {
    "STRING": "VARCHAR",
    "VARCHAR": "VARCHAR",
    "TEXT": "VARCHAR",
    "LONG": "BIGINT",
    "BIGINT": "BIGINT",
    "INT64": "BIGINT",
    "INT": "INTEGER",
    "INTEGER": "INTEGER",
    "INT32": "INTEGER",
    "SMALLINT": "SMALLINT",
    "SHORT": "SMALLINT",
    "TINYINT": "TINYINT",
    "BYTE": "TINYINT",
    "DOUBLE": "DOUBLE",
    "FLOAT8": "DOUBLE",
    "FLOAT": "FLOAT",
    "REAL": "FLOAT",
    "DATE": "DATE",
    "BOOLEAN": "BOOLEAN",
    "BOOL": "BOOLEAN",
    "TIMESTAMP": "TIMESTAMPTZ",
    "TIMESTAMP_LTZ": "TIMESTAMPTZ",
    "TIMESTAMP_NTZ": "TIMESTAMPTZ",
    "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
    "TIMESTAMPTZ": "TIMESTAMPTZ",
}

_SAFE_WIDENING = {
    "TINYINT": {"SMALLINT", "INTEGER", "BIGINT", "DOUBLE"},
    "SMALLINT": {"INTEGER", "BIGINT", "DOUBLE"},
    "INTEGER": {"BIGINT", "DOUBLE"},
    "BIGINT": {"DOUBLE"},
    "FLOAT": {"DOUBLE"},
    "DATE": {"TIMESTAMPTZ"},
}


def normalize_type_token(dtype: str) -> str:
    """Normalize DuckDB/Spark/SQL type strings for cross-engine comparison."""
    cleaned = dtype.strip().upper()
    if cleaned.startswith("DECIMAL"):
        return cleaned.replace(" ", "")
    return _TYPE_EQUIVALENCE.get(cleaned, cleaned)


def spark_datatype_to_sql(dtype: Any) -> str:
    """Convert a PySpark DataType into a portable SQL/DuckDB-compatible type name."""
    if isinstance(dtype, StringType):
        return "VARCHAR"
    if isinstance(dtype, LongType):
        return "BIGINT"
    if isinstance(dtype, IntegerType):
        return "INTEGER"
    if isinstance(dtype, DoubleType):
        return "DOUBLE"
    if isinstance(dtype, FloatType):
        return "FLOAT"
    if isinstance(dtype, DateType):
        return "DATE"
    if isinstance(dtype, BooleanType):
        return "BOOLEAN"
    if isinstance(dtype, (TimestampType, TimestampNTZType)):
        return "TIMESTAMP WITH TIME ZONE"
    if isinstance(dtype, DecimalType):
        return f"DECIMAL({dtype.precision},{dtype.scale})"
    return dtype.simpleString().upper()


def is_type_evolution_compatible(expected_type: str, actual_type: str) -> bool:
    """Check whether actual_type matches or safely widens expected_type."""
    exp = normalize_type_token(expected_type)
    act = normalize_type_token(actual_type)
    if exp == act:
        return True
    if exp in {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "FLOAT", "DOUBLE"} and act.startswith("DECIMAL"):
        return True
    return act in _SAFE_WIDENING.get(exp, set())


@dataclass(frozen=True)
class SchemaEvolutionReport:
    """Outcome of reconciling a physical Spark schema against dataset_schemas."""

    status: str  # REGISTERED_NEW | UNCHANGED | ADDITIVE_EVOLUTION | INCOMPATIBLE
    schema_version: int
    schema_hash: str
    physical_columns: List[Dict[str, Any]]
    added_columns: List[str] = field(default_factory=list)
    removed_columns: List[str] = field(default_factory=list)
    incompatible_type_changes: List[Dict[str, str]] = field(default_factory=list)
    missing_required_columns: List[str] = field(default_factory=list)
    error_message: Optional[str] = None


def extract_physical_schema(df: DataFrame) -> List[Dict[str, Any]]:
    """Extract ordered column definitions with types and nullability from Spark schema."""
    return [
        {
            "name": field.name,
            "type": spark_datatype_to_sql(field.dataType),
            "nullable": bool(field.nullable),
        }
        for field in df.schema.fields
        if not field.name.startswith("_atlas_")
    ]


class SilverSchemaRegistry:
    """Metadata-driven schema discovery and dataset_schemas integration."""

    def __init__(
        self,
        manifest_repo: ManifestRepository,
        allow_additive_evolution: bool = True,
        allow_column_removal: bool = False,
    ):
        self.manifest_repo = manifest_repo
        self.allow_additive_evolution = allow_additive_evolution
        self.allow_column_removal = allow_column_removal

    def reconcile_schema(
        self,
        tenant_id: str,
        dataset: str,
        physical_columns: List[Dict[str, Any]],
        required_columns: Sequence[str] = (),
        register_changes: bool = True,
    ) -> SchemaEvolutionReport:
        """Compare physical Spark schema with dataset_schemas and apply evolution policy."""
        fingerprint = compute_schema_hash(physical_columns)
        active_map = self.manifest_repo.get_active_schemas([(tenant_id, dataset)])
        existing: Optional[RegisteredSchema] = active_map.get((tenant_id, dataset))

        actual_map = {col["name"]: col for col in physical_columns}
        missing_contract_req = [c for c in required_columns if c not in actual_map]

        if existing is None:
            if missing_contract_req:
                return SchemaEvolutionReport(
                    status="INCOMPATIBLE",
                    schema_version=0,
                    schema_hash=fingerprint,
                    physical_columns=physical_columns,
                    missing_required_columns=missing_contract_req,
                    error_message=(
                        f"Missing required columns on initial registration for "
                        f"{tenant_id}/{dataset}: {missing_contract_req}"
                    ),
                )
            if register_changes:
                reg = self.manifest_repo.register_schema_version(
                    tenant_id=tenant_id,
                    dataset=dataset,
                    columns=physical_columns,
                    required_columns=list(required_columns),
                )
                version = reg.schema_version
            else:
                version = 1
            return SchemaEvolutionReport(
                status="REGISTERED_NEW",
                schema_version=version,
                schema_hash=fingerprint,
                physical_columns=physical_columns,
            )

        baseline_map = {col["name"]: col["type"] for col in existing.columns}
        added = [col["name"] for col in physical_columns if col["name"] not in baseline_map]
        removed = [name for name in baseline_map if name not in actual_map]
        all_required = sorted(set(existing.required_columns) | set(required_columns))
        missing_req = [c for c in all_required if c not in actual_map]

        incompatible_types: List[Dict[str, str]] = []
        for col_name, expected_type in baseline_map.items():
            if col_name in actual_map:
                actual_type = actual_map[col_name]["type"]
                if not is_type_evolution_compatible(expected_type, actual_type):
                    incompatible_types.append(
                        {
                            "column": col_name,
                            "expected_type": expected_type,
                            "actual_type": actual_type,
                        }
                    )

        errors: List[str] = []
        if missing_req:
            errors.append(f"Missing required columns: {missing_req}")
        if removed and not self.allow_column_removal:
            errors.append(f"Removed columns not permitted: {removed}")
        if incompatible_types:
            errors.append(f"Incompatible type changes: {incompatible_types}")
        if added and not self.allow_additive_evolution:
            errors.append(f"Additive columns disallowed: {added}")

        if errors:
            return SchemaEvolutionReport(
                status="INCOMPATIBLE",
                schema_version=existing.schema_version,
                schema_hash=fingerprint,
                physical_columns=physical_columns,
                added_columns=added,
                removed_columns=removed,
                incompatible_type_changes=incompatible_types,
                missing_required_columns=missing_req,
                error_message="; ".join(errors),
            )

        if added:
            if register_changes:
                reg = self.manifest_repo.register_schema_version(
                    tenant_id=tenant_id,
                    dataset=dataset,
                    columns=physical_columns,
                    required_columns=all_required,
                )
                version = reg.schema_version
            else:
                version = existing.schema_version + 1
            return SchemaEvolutionReport(
                status="ADDITIVE_EVOLUTION",
                schema_version=version,
                schema_hash=fingerprint,
                physical_columns=physical_columns,
                added_columns=added,
            )

        return SchemaEvolutionReport(
            status="UNCHANGED",
            schema_version=existing.schema_version,
            schema_hash=fingerprint,
            physical_columns=physical_columns,
        )


class SilverMetadataRepository:
    """PostgreSQL persistence for Silver processing runs and dataset outputs."""

    def __init__(self, manifest_repo: ManifestRepository, config: Optional[SilverConfig] = None):
        self.manifest_repo = manifest_repo
        self.config = config or SilverConfig.from_env()

    def verify_bronze_gate_passed(self, ingestion_run_id: str) -> Dict[str, Any]:
        """Ensure Bronze validation exists and PASSED before Silver runs."""
        latest = self.manifest_repo.get_latest_validation_status(ingestion_run_id)
        if not latest:
            raise RuntimeError(
                f"Cannot run Silver: no Bronze validation run found for '{ingestion_run_id}'"
            )
        if latest["status"] != "PASSED":
            raise RuntimeError(
                f"Cannot run Silver: Bronze validation status={latest['status']} "
                f"for '{ingestion_run_id}'"
            )
        return latest

    def get_validated_bronze_files(
        self,
        ingestion_run_id: str,
        tenant_filter: Optional[str] = None,
    ) -> Dict[Tuple[str, str], List[ExpectedFileRecord]]:
        """Group validated Bronze files by (tenant_id, dataset) for a verified run."""
        records = self.manifest_repo.get_expected_files_for_run(ingestion_run_id)
        grouped: Dict[Tuple[str, str], List[ExpectedFileRecord]] = {}
        for rec in records:
            if tenant_filter and rec.tenant_id != tenant_filter:
                continue
            if rec.outcome not in {"SUCCESS", "SKIPPED"} or rec.manifest_status != "SUCCESS":
                raise RuntimeError(
                    f"Cannot process Silver for {rec.tenant_id}/{rec.dataset}: "
                    f"manifest status={rec.manifest_status}, outcome={rec.outcome}"
                )
            grouped.setdefault((rec.tenant_id, rec.dataset), []).append(rec)
        return grouped

    _OUTPUT_COLUMNS = """
        silver_run_id::text, schema_version, canonical_version, transformation_version, input_checksums,
        silver_s3_prefix, quarantine_s3_prefix, manifest_s3_key, input_rows, accepted_rows, rejected_rows,
        deduplicated_rows, cleaned_rows, rule_rejection_counts, snapshot_id::text
    """

    def _fetch_output(self, where_sql: str, params: Tuple[Any, ...]) -> Optional[Dict[str, Any]]:
        with self.manifest_repo.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f"SELECT {self._OUTPUT_COLUMNS} FROM silver_dataset_outputs "
                    f"WHERE status = 'SUCCESS' AND {where_sql} ORDER BY published_at DESC, id DESC LIMIT 1",
                    params,
                )
                row = cur.fetchone()
        if not row:
            return None
        return {
            "silver_run_id": row[0],
            "schema_version": row[1],
            "canonical_version": row[2],
            "transformation_version": row[3],
            "input_checksums": list(row[4] or []),
            "silver_s3_prefix": row[5],
            "quarantine_s3_prefix": row[6],
            "manifest_s3_key": row[7],
            "input_rows": row[8],
            "accepted_rows": row[9],
            "rejected_rows": row[10],
            "deduplicated_rows": row[11],
            "cleaned_rows": row[12],
            "rule_rejection_counts": dict(row[13] or {}),
            "snapshot_id": row[14],
        }

    def get_previous_successful_output(
        self, tenant_id: str, dataset: str
    ) -> Optional[Dict[str, Any]]:
        """Latest SUCCESS Silver output for (tenant_id, dataset), whichever snapshot it was built from.

        Silver publishes one version per dataset in place, so this is the only output whose files still
        exist; its ``snapshot_id`` says which snapshot they were built from.
        """
        return self._fetch_output("tenant_id = %s AND dataset = %s", (tenant_id, dataset))

    def resolve_snapshot_id(
        self, tenant_id: str, dataset: str, records: Sequence[ExpectedFileRecord]
    ) -> Optional[str]:
        """The snapshot a dataset's validated input files form, or None if ingestion sealed none for them.

        A snapshot is identified by the checksums of its files, so this finds the one these records make up.
        """
        from ingestion.identity import fingerprint_checksums

        fingerprint = fingerprint_checksums(r.checksum for r in records)
        with self.manifest_repo.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT s.id::text
                    FROM dataset_snapshots s
                    JOIN logical_datasets d ON d.id = s.logical_dataset_id
                    JOIN tenants t ON t.id = d.tenant_uuid
                    WHERE t.external_id = %s AND d.name = %s AND s.content_fingerprint = %s
                    """,
                    (tenant_id, dataset, fingerprint),
                )
                row = cur.fetchone()
        return row[0] if row else None

    def start_silver_run(
        self,
        silver_run_id: str,
        ingestion_run_id: str,
        attempt_number: int,
        transformation_version: str,
    ) -> str:
        with self.manifest_repo.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO silver_processing_runs (
                        silver_run_id,
                        ingestion_run_id,
                        attempt_number,
                        transformation_version,
                        status,
                        started_at,
                        finished_at,
                        error_message
                    )
                    VALUES (%s::uuid, %s, %s, %s, 'RUNNING', NOW(), NULL, NULL)
                    ON CONFLICT (ingestion_run_id, attempt_number)
                    DO UPDATE SET
                        transformation_version = EXCLUDED.transformation_version,
                        status = 'RUNNING',
                        started_at = NOW(),
                        finished_at = NULL,
                        error_message = NULL
                    RETURNING silver_run_id::text
                    """,
                    (silver_run_id, ingestion_run_id, attempt_number, transformation_version),
                )
                persisted_id = cur.fetchone()[0]
        return persisted_id

    def record_dataset_output(
        self,
        silver_run_id: str,
        tenant_id: str,
        dataset: str,
        schema_version: Optional[int],
        canonical_version: str,
        transformation_version: str,
        input_checksums: Sequence[str],
        silver_s3_prefix: Optional[str],
        quarantine_s3_prefix: Optional[str],
        manifest_s3_key: Optional[str],
        input_rows: int,
        accepted_rows: int,
        rejected_rows: int,
        deduplicated_rows: int,
        cleaned_rows: int,
        rule_rejection_counts: Dict[str, int],
        status: str,
        error_message: Optional[str] = None,
        snapshot_id: Optional[str] = None,
    ) -> None:
        with self.manifest_repo.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO silver_dataset_outputs (
                        silver_run_id,
                        tenant_id,
                        dataset,
                        schema_version,
                        canonical_version,
                        transformation_version,
                        input_checksums,
                        silver_s3_prefix,
                        quarantine_s3_prefix,
                        manifest_s3_key,
                        input_rows,
                        accepted_rows,
                        rejected_rows,
                        deduplicated_rows,
                        cleaned_rows,
                        rule_rejection_counts,
                        status,
                        error_message,
                        snapshot_id,
                        published_at
                    )
                    VALUES (
                        %s::uuid, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s::uuid, NOW()
                    )
                    ON CONFLICT (silver_run_id, tenant_id, dataset)
                    DO UPDATE SET
                        schema_version = EXCLUDED.schema_version,
                        canonical_version = EXCLUDED.canonical_version,
                        transformation_version = EXCLUDED.transformation_version,
                        input_checksums = EXCLUDED.input_checksums,
                        silver_s3_prefix = EXCLUDED.silver_s3_prefix,
                        quarantine_s3_prefix = EXCLUDED.quarantine_s3_prefix,
                        manifest_s3_key = EXCLUDED.manifest_s3_key,
                        input_rows = EXCLUDED.input_rows,
                        accepted_rows = EXCLUDED.accepted_rows,
                        rejected_rows = EXCLUDED.rejected_rows,
                        deduplicated_rows = EXCLUDED.deduplicated_rows,
                        cleaned_rows = EXCLUDED.cleaned_rows,
                        rule_rejection_counts = EXCLUDED.rule_rejection_counts,
                        status = EXCLUDED.status,
                        error_message = EXCLUDED.error_message,
                        snapshot_id = EXCLUDED.snapshot_id,
                        published_at = NOW()
                    """,
                    (
                        silver_run_id,
                        tenant_id,
                        dataset,
                        schema_version,
                        canonical_version,
                        transformation_version,
                        json.dumps(sorted(input_checksums)),
                        silver_s3_prefix,
                        quarantine_s3_prefix,
                        manifest_s3_key,
                        input_rows,
                        accepted_rows,
                        rejected_rows,
                        deduplicated_rows,
                        cleaned_rows,
                        json.dumps(rule_rejection_counts),
                        status,
                        error_message,
                        snapshot_id,
                    ),
                )

    def finish_silver_run(
        self,
        silver_run_id: str,
        status: str,
        total_input_rows: int,
        total_accepted_rows: int,
        total_rejected_rows: int,
        total_deduplicated_rows: int,
        total_cleaned_rows: int,
        summary_json: Dict[str, Any],
        error_message: Optional[str] = None,
    ) -> None:
        with self.manifest_repo.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE silver_processing_runs
                    SET status = %s,
                        total_input_rows = %s,
                        total_accepted_rows = %s,
                        total_rejected_rows = %s,
                        total_deduplicated_rows = %s,
                        total_cleaned_rows = %s,
                        summary_json = %s::jsonb,
                        error_message = %s,
                        finished_at = NOW()
                    WHERE silver_run_id = %s::uuid
                    """,
                    (
                        status,
                        total_input_rows,
                        total_accepted_rows,
                        total_rejected_rows,
                        total_deduplicated_rows,
                        total_cleaned_rows,
                        json.dumps(summary_json, default=str),
                        error_message,
                        silver_run_id,
                    ),
                )

    def get_latest_silver_run(self, ingestion_run_id: str) -> Optional[Dict[str, Any]]:
        with self.manifest_repo.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        silver_run_id::text,
                        ingestion_run_id,
                        attempt_number,
                        transformation_version,
                        status,
                        total_input_rows,
                        total_accepted_rows,
                        total_rejected_rows,
                        total_deduplicated_rows,
                        total_cleaned_rows,
                        summary_json,
                        error_message
                    FROM silver_processing_runs
                    WHERE ingestion_run_id = %s
                    ORDER BY attempt_number DESC, started_at DESC
                    LIMIT 1
                    """,
                    (ingestion_run_id,),
                )
                row = cur.fetchone()
        if not row:
            return None
        return {
            "silver_run_id": row[0],
            "ingestion_run_id": row[1],
            "attempt_number": row[2],
            "transformation_version": row[3],
            "status": row[4],
            "total_input_rows": row[5],
            "total_accepted_rows": row[6],
            "total_rejected_rows": row[7],
            "total_deduplicated_rows": row[8],
            "total_cleaned_rows": row[9],
            "summary_json": dict(row[10] or {}),
            "error_message": row[11],
        }

    def get_silver_outputs_for_run(self, silver_run_id: str) -> List[Dict[str, Any]]:
        with self.manifest_repo.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT
                        tenant_id,
                        dataset,
                        schema_version,
                        canonical_version,
                        transformation_version,
                        input_checksums,
                        silver_s3_prefix,
                        quarantine_s3_prefix,
                        manifest_s3_key,
                        input_rows,
                        accepted_rows,
                        rejected_rows,
                        deduplicated_rows,
                        cleaned_rows,
                        rule_rejection_counts,
                        status,
                        error_message
                    FROM silver_dataset_outputs
                    WHERE silver_run_id = %s::uuid
                    ORDER BY tenant_id, dataset
                    """,
                    (silver_run_id,),
                )
                rows = cur.fetchall()
        return [
            {
                "tenant_id": r[0],
                "dataset": r[1],
                "schema_version": r[2],
                "canonical_version": r[3],
                "transformation_version": r[4],
                "input_checksums": list(r[5] or []),
                "silver_s3_prefix": r[6],
                "quarantine_s3_prefix": r[7],
                "manifest_s3_key": r[8],
                "input_rows": r[9],
                "accepted_rows": r[10],
                "rejected_rows": r[11],
                "deduplicated_rows": r[12],
                "cleaned_rows": r[13],
                "rule_rejection_counts": dict(r[14] or {}),
                "status": r[15],
                "error_message": r[16],
            }
            for r in rows
        ]
