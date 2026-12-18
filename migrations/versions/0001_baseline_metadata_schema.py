"""Baseline: the metadata schema as it was created by ``scripts/init_metadata.py``.

Revision ID: 0001
Revises:
Create Date: 2026-12-16

This is the old ``DDL`` text, unchanged. Every statement is ``IF NOT EXISTS`` on purpose: databases
created before Alembic already contain these tables (and have no ``alembic_version``), and
``upgrade head`` must work on them and on a fresh database without a manual ``stamp``.
Later revisions use normal ``op.*`` operations.
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

BASELINE_SQL = """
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


def upgrade() -> None:
    op.get_bind().exec_driver_sql(BASELINE_SQL)


def downgrade() -> None:
    raise NotImplementedError(
        "The baseline cannot be downgraded: it would drop every metadata table. "
        "Restore from a backup if you really need to go back."
    )
