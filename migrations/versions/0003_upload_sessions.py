"""Upload sessions (presigned uploads) and tenant status.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-17

A session is one authorised attempt to upload one file for one logical dataset. It records what the
caller *declared* (file name, size, optional sha256) so the API can hold the upload to it, where the
object was put, and how it ended. ``completed`` sessions point at the immutable artifact they created
(or matched, when the same content was already known).

Lifecycle: ``pending`` -> ``completed`` | ``rejected`` | ``expired``; a completed session is then
``staged`` (copied to the landing zone for ingestion) or ``superseded`` (a newer completed upload of
the same dataset was staged instead).

``tenants.status`` lets a tenant be suspended without deleting anything.
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

# No percent signs in this file: the SQL is sent through the DB-API without parameters.

UPGRADE = """
ALTER TABLE tenants ADD COLUMN status TEXT NOT NULL DEFAULT 'active';
ALTER TABLE tenants ADD CONSTRAINT tenants_status_check CHECK (status IN ('active', 'suspended'));

CREATE TABLE upload_sessions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_uuid UUID NOT NULL,
    logical_dataset_id UUID NOT NULL,
    requested_filename TEXT NOT NULL,
    declared_size_bytes BIGINT NOT NULL,
    declared_sha256 VARCHAR(64),
    content_type TEXT NOT NULL,
    s3_bucket TEXT NOT NULL,
    s3_key TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    error_message TEXT,
    created_by TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    staged_at TIMESTAMPTZ,
    artifact_id UUID REFERENCES upload_artifacts (id),
    CONSTRAINT upload_sessions_dataset_fk
        FOREIGN KEY (logical_dataset_id, tenant_uuid) REFERENCES logical_datasets (id, tenant_uuid),
    CONSTRAINT upload_sessions_status_check
        CHECK (status IN ('pending', 'completed', 'rejected', 'expired', 'staged', 'superseded')),
    CONSTRAINT upload_sessions_size_check CHECK (declared_size_bytes > 0),
    CONSTRAINT upload_sessions_sha256_check CHECK (declared_sha256 IS NULL OR declared_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT upload_sessions_key_unique UNIQUE (s3_bucket, s3_key),
    CONSTRAINT upload_sessions_artifact_required CHECK (
        status NOT IN ('completed', 'staged', 'superseded') OR artifact_id IS NOT NULL
    )
);
CREATE INDEX idx_upload_sessions_tenant_status ON upload_sessions (tenant_uuid, status);
CREATE INDEX idx_upload_sessions_pending_expiry ON upload_sessions (expires_at) WHERE status = 'pending';
"""

DOWNGRADE = """
DROP TABLE IF EXISTS upload_sessions;
ALTER TABLE tenants DROP CONSTRAINT IF EXISTS tenants_status_check;
ALTER TABLE tenants DROP COLUMN IF EXISTS status;
"""


def upgrade() -> None:
    op.get_bind().exec_driver_sql(UPGRADE)


def downgrade() -> None:
    op.get_bind().exec_driver_sql(DOWNGRADE)
