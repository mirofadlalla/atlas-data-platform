"""Identity model: tenant, logical dataset, upload artifact, dataset snapshot.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-16

Separates what used to be one thing (a file name) into:

* ``tenants``            a tenant has a stable UUID; ``external_id`` is the name used so far
                         (the landing folder name) and is what an auth layer will map to the UUID.
* ``logical_datasets``   the dataset a tenant thinks in terms of ("orders"), unique per tenant.
* ``upload_artifacts``   one immutable uploaded file, identified by its content checksum.
                         ``display_filename`` is only a label.
* ``dataset_snapshots``  an immutable, consistent set of artifacts of one logical dataset,
                         identified by a fingerprint of their checksums.
* ``snapshot_artifacts`` the members of a snapshot.

Cross-tenant mixing is impossible at the database level: every link carries ``tenant_uuid`` and
``logical_dataset_id`` in a composite foreign key. Existing ``ingestion_manifest`` rows are backfilled
and linked through the new nullable ``artifact_id``; the old text ``tenant_id`` columns elsewhere are
left alone for now.
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

# No percent signs anywhere in this file: the SQL is sent through the DB-API without parameters.

CREATE_TABLES = """
CREATE TABLE tenants (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    external_id TEXT NOT NULL,
    display_name TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT tenants_external_id_unique UNIQUE (external_id),
    CONSTRAINT tenants_external_id_not_blank CHECK (length(btrim(external_id)) > 0)
);

CREATE TABLE logical_datasets (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_uuid UUID NOT NULL REFERENCES tenants (id),
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT logical_datasets_name_unique UNIQUE (tenant_uuid, name),
    CONSTRAINT logical_datasets_name_not_blank CHECK (length(btrim(name)) > 0),
    CONSTRAINT logical_datasets_key UNIQUE (id, tenant_uuid)
);

CREATE TABLE upload_artifacts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_uuid UUID NOT NULL,
    logical_dataset_id UUID NOT NULL,
    display_filename TEXT NOT NULL,
    content_checksum VARCHAR(64) NOT NULL,
    size_bytes BIGINT,
    media_type TEXT,
    storage_key TEXT,
    uploaded_by TEXT,
    uploaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT upload_artifacts_dataset_fk
        FOREIGN KEY (logical_dataset_id, tenant_uuid) REFERENCES logical_datasets (id, tenant_uuid),
    CONSTRAINT upload_artifacts_content_unique UNIQUE (tenant_uuid, logical_dataset_id, content_checksum),
    CONSTRAINT upload_artifacts_key UNIQUE (id, tenant_uuid, logical_dataset_id)
);

CREATE TABLE dataset_snapshots (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_uuid UUID NOT NULL,
    logical_dataset_id UUID NOT NULL,
    content_fingerprint VARCHAR(64) NOT NULL,
    ingestion_run_id VARCHAR(128) REFERENCES ingestion_runs (run_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT dataset_snapshots_dataset_fk
        FOREIGN KEY (logical_dataset_id, tenant_uuid) REFERENCES logical_datasets (id, tenant_uuid),
    CONSTRAINT dataset_snapshots_fingerprint_unique UNIQUE (logical_dataset_id, content_fingerprint),
    CONSTRAINT dataset_snapshots_key UNIQUE (id, tenant_uuid, logical_dataset_id)
);

CREATE TABLE snapshot_artifacts (
    snapshot_id UUID NOT NULL,
    artifact_id UUID NOT NULL,
    tenant_uuid UUID NOT NULL,
    logical_dataset_id UUID NOT NULL,
    PRIMARY KEY (snapshot_id, artifact_id),
    CONSTRAINT snapshot_artifacts_snapshot_fk
        FOREIGN KEY (snapshot_id, tenant_uuid, logical_dataset_id)
        REFERENCES dataset_snapshots (id, tenant_uuid, logical_dataset_id),
    CONSTRAINT snapshot_artifacts_artifact_fk
        FOREIGN KEY (artifact_id, tenant_uuid, logical_dataset_id)
        REFERENCES upload_artifacts (id, tenant_uuid, logical_dataset_id)
);

ALTER TABLE ingestion_manifest ADD COLUMN artifact_id UUID REFERENCES upload_artifacts (id);
CREATE INDEX idx_manifest_artifact ON ingestion_manifest (artifact_id);
CREATE INDEX idx_snapshots_dataset_time ON dataset_snapshots (logical_dataset_id, created_at DESC);
"""

CREATE_TRIGGERS = """
CREATE FUNCTION atlas_forbid_change() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION USING MESSAGE = TG_OP || ' on ' || TG_TABLE_NAME || ' is not allowed: its rows are immutable';
END
$$ LANGUAGE plpgsql;

CREATE FUNCTION atlas_artifact_content_immutable() RETURNS trigger AS $$
BEGIN
    IF NEW.tenant_uuid IS DISTINCT FROM OLD.tenant_uuid
       OR NEW.logical_dataset_id IS DISTINCT FROM OLD.logical_dataset_id
       OR NEW.content_checksum IS DISTINCT FROM OLD.content_checksum
       OR NEW.uploaded_at IS DISTINCT FROM OLD.uploaded_at
       OR (OLD.size_bytes IS NOT NULL AND NEW.size_bytes IS DISTINCT FROM OLD.size_bytes) THEN
        RAISE EXCEPTION USING MESSAGE = 'upload_artifacts content is immutable; only display_filename, media_type, storage_key and uploaded_by may change';
    END IF;
    RETURN NEW;
END
$$ LANGUAGE plpgsql;

CREATE TRIGGER upload_artifacts_content_immutable
    BEFORE UPDATE ON upload_artifacts
    FOR EACH ROW EXECUTE FUNCTION atlas_artifact_content_immutable();

CREATE TRIGGER dataset_snapshots_immutable
    BEFORE UPDATE OR DELETE ON dataset_snapshots
    FOR EACH ROW EXECUTE FUNCTION atlas_forbid_change();

CREATE TRIGGER snapshot_artifacts_immutable
    BEFORE UPDATE OR DELETE ON snapshot_artifacts
    FOR EACH ROW EXECUTE FUNCTION atlas_forbid_change();
"""

# Databases that predate this revision already hold ingested files: give each one an identity.
BACKFILL = """
INSERT INTO tenants (external_id)
SELECT DISTINCT tenant_id FROM ingestion_manifest WHERE length(btrim(tenant_id)) > 0
ON CONFLICT DO NOTHING;

INSERT INTO logical_datasets (tenant_uuid, name)
SELECT DISTINCT t.id, m.dataset
FROM ingestion_manifest m JOIN tenants t ON t.external_id = m.tenant_id
WHERE length(btrim(m.dataset)) > 0
ON CONFLICT DO NOTHING;

INSERT INTO upload_artifacts (tenant_uuid, logical_dataset_id, display_filename, content_checksum, uploaded_at)
SELECT t.id, d.id, m.source_file, m.checksum, m.created_at
FROM ingestion_manifest m
JOIN tenants t ON t.external_id = m.tenant_id
JOIN logical_datasets d ON d.tenant_uuid = t.id AND d.name = m.dataset
ON CONFLICT DO NOTHING;

UPDATE ingestion_manifest m
SET artifact_id = a.id
FROM upload_artifacts a
JOIN tenants t ON t.id = a.tenant_uuid
JOIN logical_datasets d ON d.id = a.logical_dataset_id
WHERE t.external_id = m.tenant_id AND d.name = m.dataset AND a.content_checksum = m.checksum;
"""

DROP_ALL = """
DROP INDEX IF EXISTS idx_manifest_artifact;
ALTER TABLE ingestion_manifest DROP COLUMN IF EXISTS artifact_id;
DROP TABLE IF EXISTS snapshot_artifacts;
DROP TABLE IF EXISTS dataset_snapshots;
DROP TABLE IF EXISTS upload_artifacts;
DROP TABLE IF EXISTS logical_datasets;
DROP TABLE IF EXISTS tenants;
DROP FUNCTION IF EXISTS atlas_artifact_content_immutable();
DROP FUNCTION IF EXISTS atlas_forbid_change();
"""


def upgrade() -> None:
    bind = op.get_bind()
    for block in (CREATE_TABLES, CREATE_TRIGGERS, BACKFILL):
        bind.exec_driver_sql(block)


def downgrade() -> None:
    op.get_bind().exec_driver_sql(DROP_ALL)
