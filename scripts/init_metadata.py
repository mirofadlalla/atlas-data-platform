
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


if __name__ == "__main__":
    ensure_manifest_table()
