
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

CREATE INDEX IF NOT EXISTS idx_manifest_tenant_dataset
ON ingestion_manifest (tenant_id, dataset);

CREATE INDEX IF NOT EXISTS idx_manifest_status
ON ingestion_manifest (status);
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


def get_manifest_status(tenant_id, dataset, checksum):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status
                FROM ingestion_manifest
                WHERE tenant_id = %s
                  AND dataset = %s
                  AND checksum = %s
                """,
                (tenant_id, dataset, checksum),
            )
            result = cur.fetchone()

    return result[0] if result else None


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
                    status,
                    ingested_at,
                    error_message
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)

                ON CONFLICT (tenant_id, dataset, checksum)
                DO UPDATE SET
                    source_file = EXCLUDED.source_file,
                    row_count = EXCLUDED.row_count,
                    s3_key = EXCLUDED.s3_key,
                    status = EXCLUDED.status,
                    ingested_at = EXCLUDED.ingested_at,
                    error_message = EXCLUDED.error_message,
                    updated_at = NOW()
                """,
                (
                    tenant_id,
                    dataset,
                    source_file,
                    checksum,
                    row_count,
                    s3_key,
                    status,
                    ingested_at,
                    error_message,
                ),
            )
