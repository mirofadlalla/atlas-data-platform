
import os
import psycopg


DDL = """
CREATE TABLE IF NOT EXISTS ingestion_manifest (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    dataset VARCHAR(100) NOT NULL,
    source_file VARCHAR(255) NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    row_count BIGINT,
    s3_key TEXT,
    file_size_bytes BIGINT,
    parquet_checksum VARCHAR(64),
    status VARCHAR(20) NOT NULL,
    ingested_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    error_message TEXT,

    CONSTRAINT valid_ingestion_status
        CHECK (status IN ('SUCCESS', 'FAILED')),

    CONSTRAINT unique_ingestion
        UNIQUE (tenant_id, dataset, checksum)
);

ALTER TABLE ingestion_manifest
    ADD COLUMN IF NOT EXISTS file_size_bytes BIGINT;

ALTER TABLE ingestion_manifest
    ADD COLUMN IF NOT EXISTS parquet_checksum VARCHAR(64);

CREATE INDEX IF NOT EXISTS idx_manifest_tenant_dataset
ON ingestion_manifest (tenant_id, dataset);

CREATE INDEX IF NOT EXISTS idx_manifest_status
ON ingestion_manifest (status);

CREATE INDEX IF NOT EXISTS idx_manifest_s3_key
ON ingestion_manifest (s3_key);

CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id VARCHAR(128) PRIMARY KEY,
    dag_id VARCHAR(128),
    status VARCHAR(20) NOT NULL,
    expected_file_count INT NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    error_summary TEXT,

    CONSTRAINT valid_ingestion_run_status
        CHECK (status IN ('RUNNING', 'SUCCESS', 'PARTIAL_FAILURE', 'FAILED'))
);

CREATE TABLE IF NOT EXISTS ingestion_run_files (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id VARCHAR(128) NOT NULL REFERENCES ingestion_runs(run_id) ON DELETE CASCADE,
    manifest_id BIGINT REFERENCES ingestion_manifest(id),
    tenant_id VARCHAR(100) NOT NULL,
    dataset VARCHAR(100) NOT NULL,
    source_file VARCHAR(255) NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    outcome VARCHAR(20) NOT NULL,
    error_message TEXT,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT valid_run_file_outcome
        CHECK (outcome IN ('SUCCESS', 'FAILED', 'SKIPPED')),

    CONSTRAINT unique_run_file
        UNIQUE (run_id, tenant_id, dataset, checksum)
);

CREATE INDEX IF NOT EXISTS idx_run_files_run_id
ON ingestion_run_files (run_id);

CREATE INDEX IF NOT EXISTS idx_run_files_manifest_id
ON ingestion_run_files (manifest_id);

CREATE TABLE IF NOT EXISTS dataset_schemas (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    dataset VARCHAR(100) NOT NULL,
    schema_version INT NOT NULL,
    schema_hash VARCHAR(64) NOT NULL,
    columns_json JSONB NOT NULL,
    required_columns JSONB NOT NULL DEFAULT '[]'::jsonb,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT unique_dataset_schema_version
        UNIQUE (tenant_id, dataset, schema_version)
);

CREATE INDEX IF NOT EXISTS idx_dataset_schemas_active
ON dataset_schemas (tenant_id, dataset, is_active);

CREATE TABLE IF NOT EXISTS validation_runs (
    validation_run_id UUID PRIMARY KEY,
    run_id VARCHAR(128) NOT NULL REFERENCES ingestion_runs(run_id) ON DELETE CASCADE,
    attempt_number INT NOT NULL DEFAULT 1,
    status VARCHAR(20) NOT NULL,
    expected_files INT NOT NULL DEFAULT 0,
    actual_files INT NOT NULL DEFAULT 0,
    validated_files INT NOT NULL DEFAULT 0,
    missing_files_count INT NOT NULL DEFAULT 0,
    unexpected_files_count INT NOT NULL DEFAULT 0,
    duplicate_registrations_count INT NOT NULL DEFAULT 0,
    total_rows BIGINT NOT NULL DEFAULT 0,
    failed_checks_count INT NOT NULL DEFAULT 0,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,

    CONSTRAINT valid_validation_run_status
        CHECK (status IN ('PASSED', 'FAILED')),

    CONSTRAINT unique_validation_attempt
        UNIQUE (run_id, attempt_number)
);

CREATE INDEX IF NOT EXISTS idx_validation_runs_run_id
ON validation_runs (run_id);

CREATE TABLE IF NOT EXISTS validation_results (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    validation_run_id UUID NOT NULL REFERENCES validation_runs(validation_run_id) ON DELETE CASCADE,
    manifest_id BIGINT REFERENCES ingestion_manifest(id),
    tenant_id VARCHAR(100),
    dataset VARCHAR(100),
    s3_key TEXT,
    status VARCHAR(20) NOT NULL,
    actual_row_count BIGINT,
    expected_row_count BIGINT,
    schema_status VARCHAR(30),
    failed_checks JSONB NOT NULL DEFAULT '[]'::jsonb,
    validated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT valid_validation_result_status
        CHECK (status IN ('PASSED', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_validation_results_run_id
ON validation_results (validation_run_id);

CREATE TABLE IF NOT EXISTS silver_processing_runs (
    silver_run_id UUID PRIMARY KEY,
    ingestion_run_id VARCHAR(128) NOT NULL REFERENCES ingestion_runs(run_id) ON DELETE CASCADE,
    attempt_number INT NOT NULL DEFAULT 1,
    transformation_version VARCHAR(32) NOT NULL,
    status VARCHAR(20) NOT NULL,
    total_input_rows BIGINT NOT NULL DEFAULT 0,
    total_accepted_rows BIGINT NOT NULL DEFAULT 0,
    total_rejected_rows BIGINT NOT NULL DEFAULT 0,
    total_deduplicated_rows BIGINT NOT NULL DEFAULT 0,
    total_cleaned_rows BIGINT NOT NULL DEFAULT 0,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    error_message TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,

    CONSTRAINT valid_silver_run_status
        CHECK (status IN ('RUNNING', 'SUCCESS', 'PARTIAL_FAILURE', 'FAILED')),

    CONSTRAINT unique_silver_attempt
        UNIQUE (ingestion_run_id, attempt_number)
);

CREATE INDEX IF NOT EXISTS idx_silver_runs_ingestion_run
ON silver_processing_runs (ingestion_run_id);

CREATE TABLE IF NOT EXISTS silver_dataset_outputs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    silver_run_id UUID NOT NULL REFERENCES silver_processing_runs(silver_run_id) ON DELETE CASCADE,
    tenant_id VARCHAR(100) NOT NULL,
    dataset VARCHAR(100) NOT NULL,
    schema_version INT,
    canonical_version VARCHAR(32) NOT NULL,
    transformation_version VARCHAR(32) NOT NULL,
    input_checksums JSONB NOT NULL DEFAULT '[]'::jsonb,
    silver_s3_prefix TEXT,
    quarantine_s3_prefix TEXT,
    manifest_s3_key TEXT,
    input_rows BIGINT NOT NULL DEFAULT 0,
    accepted_rows BIGINT NOT NULL DEFAULT 0,
    rejected_rows BIGINT NOT NULL DEFAULT 0,
    deduplicated_rows BIGINT NOT NULL DEFAULT 0,
    cleaned_rows BIGINT NOT NULL DEFAULT 0,
    rule_rejection_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    status VARCHAR(20) NOT NULL,
    error_message TEXT,
    published_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT valid_silver_output_status
        CHECK (status IN ('SUCCESS', 'SKIPPED', 'FAILED')),

    CONSTRAINT unique_silver_dataset_output
        UNIQUE (silver_run_id, tenant_id, dataset)
);

CREATE INDEX IF NOT EXISTS idx_silver_outputs_tenant_dataset
ON silver_dataset_outputs (tenant_id, dataset, status);

CREATE TABLE IF NOT EXISTS dataset_profiles (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    dataset VARCHAR(100) NOT NULL,
    manifest_id BIGINT REFERENCES ingestion_manifest(id) ON DELETE CASCADE,
    source_checksum VARCHAR(64) NOT NULL,
    profile_version INT NOT NULL,
    row_count BIGINT NOT NULL,
    column_count INT NOT NULL,
    profile_json JSONB NOT NULL,
    profiled_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT unique_dataset_profile
        UNIQUE (tenant_id, dataset, source_checksum, profile_version)
);

CREATE INDEX IF NOT EXISTS idx_dataset_profiles_latest
ON dataset_profiles (tenant_id, dataset, profiled_at DESC);

CREATE TABLE IF NOT EXISTS schema_inference_runs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    version INT NOT NULL,
    classifier_version INT NOT NULL,
    inference_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT unique_tenant_inference_version UNIQUE (tenant_id, version)
);

CREATE TABLE IF NOT EXISTS dataset_contracts (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    dataset VARCHAR(100) NOT NULL,
    version INT NOT NULL,
    status VARCHAR(20) NOT NULL,
    contract_hash VARCHAR(64) NOT NULL,
    contract_json JSONB NOT NULL,
    change_summary JSONB NOT NULL DEFAULT '[]'::jsonb,
    held_reasons JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_by VARCHAR(100) NOT NULL DEFAULT 'auto-policy',
    approved_by VARCHAR(100),
    approved_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT valid_contract_status
        CHECK (status IN ('draft', 'proposed', 'approved', 'deprecated')),

    CONSTRAINT unique_dataset_contract_version
        UNIQUE (tenant_id, dataset, version)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_approved_contract_per_dataset
ON dataset_contracts (tenant_id, dataset)
WHERE status = 'approved';

CREATE INDEX IF NOT EXISTS idx_dataset_contracts_lookup
ON dataset_contracts (tenant_id, dataset, version DESC);

CREATE TABLE IF NOT EXISTS serving_loads (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    dataset VARCHAR(100) NOT NULL,
    silver_source TEXT NOT NULL,
    contract_hash VARCHAR(64) NOT NULL,
    loader_version INT NOT NULL,
    row_count BIGINT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_serving_loads_latest
ON serving_loads (tenant_id, dataset, loaded_at DESC);

CREATE TABLE IF NOT EXISTS tenant_catalogs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    version INT NOT NULL,
    fingerprint VARCHAR(64) NOT NULL,
    catalog_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT unique_tenant_catalog_version UNIQUE (tenant_id, version)
);

CREATE TABLE IF NOT EXISTS agent_query_audit (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(100) NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    tool VARCHAR(50) NOT NULL,
    role VARCHAR(50),
    request_id VARCHAR(100),
    question TEXT,
    sql_text TEXT,
    status VARCHAR(20),
    row_count BIGINT,
    latency_ms INT,
    errors JSONB
);

CREATE INDEX IF NOT EXISTS idx_agent_audit_tenant_time
ON agent_query_audit (tenant_id, occurred_at DESC);
"""


def get_connection():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "atlas_metadata"),
        user=os.getenv("POSTGRES_USER", "atlas"),
        password=os.environ["POSTGRES_PASSWORD"],
    )


def ensure_manifest_table():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(DDL)

    print("Metadata schema is ready.")


def get_manifest_record(tenant_id, dataset, checksum):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, status, s3_key, row_count, file_size_bytes, parquet_checksum
                FROM ingestion_manifest
                WHERE tenant_id = %s
                  AND dataset = %s
                  AND checksum = %s
                """,
                (tenant_id, dataset, checksum),
            )
            row = cur.fetchone()

    if not row:
        return None
    return {
        "id": row[0],
        "status": row[1],
        "s3_key": row[2],
        "row_count": row[3],
        "file_size_bytes": row[4],
        "parquet_checksum": row[5],
    }


def get_manifest_status(tenant_id, dataset, checksum):
    record = get_manifest_record(tenant_id, dataset, checksum)
    return record["status"] if record else None


def record_manifest(
    tenant_id,
    dataset,
    source_file,
    checksum,
    status,
    row_count=None,
    s3_key=None,
    ingested_at=None,
    error_message=None,
    file_size_bytes=None,
    parquet_checksum=None,
):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingestion_manifest (
                    tenant_id,
                    dataset,
                    source_file,
                    checksum,
                    row_count,
                    s3_key,
                    file_size_bytes,
                    parquet_checksum,
                    status,
                    ingested_at,
                    error_message
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)

                ON CONFLICT (tenant_id, dataset, checksum)
                DO UPDATE SET
                    source_file = EXCLUDED.source_file,
                    row_count = EXCLUDED.row_count,
                    s3_key = EXCLUDED.s3_key,
                    file_size_bytes = EXCLUDED.file_size_bytes,
                    parquet_checksum = EXCLUDED.parquet_checksum,
                    status = EXCLUDED.status,
                    ingested_at = EXCLUDED.ingested_at,
                    error_message = EXCLUDED.error_message,
                    updated_at = NOW()
                RETURNING id
                """,
                (
                    tenant_id,
                    dataset,
                    source_file,
                    checksum,
                    row_count,
                    s3_key,
                    file_size_bytes,
                    parquet_checksum,
                    status,
                    ingested_at,
                    error_message,
                ),
            )
            row = cur.fetchone()
    return row[0] if row else None


def start_ingestion_run(run_id, dag_id=None, expected_file_count=0):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingestion_runs (
                    run_id,
                    dag_id,
                    status,
                    expected_file_count,
                    started_at,
                    finished_at,
                    error_summary
                )
                VALUES (%s, %s, 'RUNNING', %s, NOW(), NULL, NULL)
                ON CONFLICT (run_id)
                DO UPDATE SET
                    dag_id = COALESCE(EXCLUDED.dag_id, ingestion_runs.dag_id),
                    status = 'RUNNING',
                    expected_file_count = EXCLUDED.expected_file_count,
                    finished_at = NULL,
                    error_summary = NULL
                """,
                (run_id, dag_id, expected_file_count),
            )


def finish_ingestion_run(run_id, status, expected_file_count=None, error_summary=None):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ingestion_runs
                SET status = %s,
                    expected_file_count = COALESCE(%s, expected_file_count),
                    finished_at = NOW(),
                    error_summary = %s
                WHERE run_id = %s
                """,
                (status, expected_file_count, error_summary, run_id),
            )


def record_run_file(
    run_id,
    manifest_id,
    tenant_id,
    dataset,
    source_file,
    checksum,
    outcome,
    error_message=None,
):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingestion_run_files (
                    run_id,
                    manifest_id,
                    tenant_id,
                    dataset,
                    source_file,
                    checksum,
                    outcome,
                    error_message
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, tenant_id, dataset, checksum)
                DO UPDATE SET
                    manifest_id = COALESCE(EXCLUDED.manifest_id, ingestion_run_files.manifest_id),
                    source_file = EXCLUDED.source_file,
                    outcome = EXCLUDED.outcome,
                    error_message = EXCLUDED.error_message,
                    recorded_at = NOW()
                """,
                (
                    run_id,
                    manifest_id,
                    tenant_id,
                    dataset,
                    source_file,
                    checksum,
                    outcome,
                    error_message,
                ),
            )




def record_profile(tenant_id, dataset, manifest_id, source_checksum, profile_version, row_count, column_count, profile_json):
    """Store (or replace) the column profile of one landed file. profile_json is a JSON string."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dataset_profiles (
                    tenant_id, dataset, manifest_id, source_checksum,
                    profile_version, row_count, column_count, profile_json
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (tenant_id, dataset, source_checksum, profile_version)
                DO UPDATE SET
                    manifest_id = EXCLUDED.manifest_id,
                    row_count = EXCLUDED.row_count,
                    column_count = EXCLUDED.column_count,
                    profile_json = EXCLUDED.profile_json,
                    profiled_at = NOW()
                RETURNING id
                """,
                (tenant_id, dataset, manifest_id, source_checksum, profile_version,
                 row_count, column_count, profile_json),
            )
            row = cur.fetchone()
    return row[0] if row else None


def get_latest_profile(tenant_id, dataset):
    """Return the most recent profile dict for a tenant dataset, or None."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT profile_json
                FROM dataset_profiles
                WHERE tenant_id = %s AND dataset = %s
                ORDER BY profiled_at DESC
                LIMIT 1
                """,
                (tenant_id, dataset),
            )
            row = cur.fetchone()
    return row[0] if row else None


def get_latest_success_manifests(tenant_id):
    """Latest SUCCESS manifest row per dataset for a tenant: [{id, dataset, s3_key, checksum}]."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (dataset) id, dataset, s3_key, checksum
                FROM ingestion_manifest
                WHERE tenant_id = %s AND status = 'SUCCESS'
                ORDER BY dataset, ingested_at DESC
                """,
                (tenant_id,),
            )
            rows = cur.fetchall()
    return [{"id": r[0], "dataset": r[1], "s3_key": r[2], "checksum": r[3]} for r in rows]


def record_inference(tenant_id, classifier_version, inference_json):
    """Store a new tenant inference (classification + relationships) as the next version. inference_json is a JSON string."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO schema_inference_runs (tenant_id, version, classifier_version, inference_json)
                SELECT %s, COALESCE(MAX(version), 0) + 1, %s, %s::jsonb
                FROM schema_inference_runs WHERE tenant_id = %s
                RETURNING version
                """,
                (tenant_id, classifier_version, inference_json, tenant_id),
            )
            row = cur.fetchone()
    return row[0] if row else None


def get_latest_inference(tenant_id):
    """Return the most recent inference dict for a tenant, or None."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT inference_json FROM schema_inference_runs WHERE tenant_id = %s ORDER BY version DESC LIMIT 1",
                (tenant_id,),
            )
            row = cur.fetchone()
    return row[0] if row else None


def _contract_row(row):
    return {
        "version": row[0], "status": row[1], "contract_hash": row[2], "contract": row[3],
        "change_summary": row[4], "held_reasons": row[5], "created_by": row[6],
        "approved_by": row[7], "approved_at": row[8],
    }


_CONTRACT_COLUMNS = "version, status, contract_hash, contract_json, change_summary, held_reasons, created_by, approved_by, approved_at"


def get_approved_contract(tenant_id, dataset):
    """The single approved contract for a dataset, or None."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT {_CONTRACT_COLUMNS} FROM dataset_contracts "
                "WHERE tenant_id = %s AND dataset = %s AND status = 'approved'",
                (tenant_id, dataset),
            )
            row = cur.fetchone()
    return _contract_row(row) if row else None


def get_latest_contract(tenant_id, dataset):
    """Newest contract version in any status, or None."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT {_CONTRACT_COLUMNS} FROM dataset_contracts "
                "WHERE tenant_id = %s AND dataset = %s ORDER BY version DESC LIMIT 1",
                (tenant_id, dataset),
            )
            row = cur.fetchone()
    return _contract_row(row) if row else None


def list_contracts_by_status(tenant_id, status):
    """Newest contract per dataset in the given status."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT DISTINCT ON (dataset) dataset, {_CONTRACT_COLUMNS} FROM dataset_contracts "
                "WHERE tenant_id = %s AND status = %s ORDER BY dataset, version DESC",
                (tenant_id, status),
            )
            rows = cur.fetchall()
    return {r[0]: _contract_row(r[1:]) for r in rows}


def insert_contract(tenant_id, dataset, status, contract_json, contract_hash, change_summary_json, held_reasons_json, created_by="auto-policy"):
    """Insert the next contract version. status 'approved' deprecates the previous approved one in the same transaction.

    JSON arguments are JSON strings. Returns the new version number.
    """
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COALESCE(MAX(version), 0) + 1 FROM dataset_contracts WHERE tenant_id = %s AND dataset = %s",
                (tenant_id, dataset),
            )
            version = cur.fetchone()[0]
            if status == "approved":
                cur.execute(
                    "UPDATE dataset_contracts SET status = 'deprecated' "
                    "WHERE tenant_id = %s AND dataset = %s AND status = 'approved'",
                    (tenant_id, dataset),
                )
            cur.execute(
                """
                INSERT INTO dataset_contracts (
                    tenant_id, dataset, version, status, contract_hash, contract_json,
                    change_summary, held_reasons, created_by, approved_by, approved_at
                )
                VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s::jsonb, %s,
                        CASE WHEN %s = 'approved' THEN %s END,
                        CASE WHEN %s = 'approved' THEN NOW() END)
                """,
                (tenant_id, dataset, version, status, contract_hash, contract_json,
                 change_summary_json, held_reasons_json, created_by, status, created_by, status),
            )
    return version


def approve_contract(tenant_id, dataset, version, approved_by):
    """Approve a proposed contract version; the previous approved version becomes deprecated. Returns True if approved."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM dataset_contracts WHERE tenant_id = %s AND dataset = %s AND version = %s FOR UPDATE",
                (tenant_id, dataset, version),
            )
            row = cur.fetchone()
            if not row or row[0] != "proposed":
                return False
            cur.execute(
                "UPDATE dataset_contracts SET status = 'deprecated' "
                "WHERE tenant_id = %s AND dataset = %s AND status = 'approved'",
                (tenant_id, dataset),
            )
            cur.execute(
                "UPDATE dataset_contracts SET status = 'approved', approved_by = %s, approved_at = NOW() "
                "WHERE tenant_id = %s AND dataset = %s AND version = %s",
                (approved_by, tenant_id, dataset, version),
            )
    return True


def list_tenants():
    """Tenants that have at least one successful Bronze file."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT tenant_id FROM ingestion_manifest WHERE status = 'SUCCESS' ORDER BY tenant_id")
            return [r[0] for r in cur.fetchall()]


def get_last_serving_load(tenant_id, dataset):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT silver_source, contract_hash, loader_version, row_count, loaded_at FROM serving_loads "
                "WHERE tenant_id = %s AND dataset = %s ORDER BY loaded_at DESC, id DESC LIMIT 1",
                (tenant_id, dataset),
            )
            row = cur.fetchone()
    if not row:
        return None
    return {"silver_source": row[0], "contract_hash": row[1], "loader_version": row[2], "row_count": row[3], "loaded_at": row[4]}


def record_serving_load(tenant_id, dataset, silver_source, contract_hash, loader_version, row_count):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO serving_loads (tenant_id, dataset, silver_source, contract_hash, loader_version, row_count) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                (tenant_id, dataset, silver_source, contract_hash, loader_version, row_count),
            )


def record_catalog(tenant_id, fingerprint, catalog_json):
    """Store a new catalog version unless the latest one has the same fingerprint. Returns the version in force."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT version, fingerprint FROM tenant_catalogs WHERE tenant_id = %s ORDER BY version DESC LIMIT 1",
                (tenant_id,),
            )
            latest = cur.fetchone()
            if latest and latest[1] == fingerprint:
                return latest[0]
            version = (latest[0] if latest else 0) + 1
            cur.execute(
                "INSERT INTO tenant_catalogs (tenant_id, version, fingerprint, catalog_json) VALUES (%s, %s, %s, %s::jsonb)",
                (tenant_id, version, fingerprint, catalog_json),
            )
    return version


def get_latest_catalog(tenant_id):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT catalog_json FROM tenant_catalogs WHERE tenant_id = %s ORDER BY version DESC LIMIT 1",
                (tenant_id,),
            )
            row = cur.fetchone()
    return row[0] if row else None


def record_agent_audit(event):
    """Persist one agent tool call. ``event`` is the dict produced by serving.agent_tools."""
    import json as _json

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO agent_query_audit (tenant_id, tool, role, request_id, question, sql_text, status, row_count, latency_ms, errors) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)",
                (event["tenant_id"], event["tool"], event.get("role"), event.get("request_id"), event.get("question"),
                 event.get("sql"), event.get("status"), event.get("row_count"), event.get("latency_ms"),
                 _json.dumps(event.get("errors") or [])),
            )

if __name__ == "__main__":
    ensure_manifest_table()
