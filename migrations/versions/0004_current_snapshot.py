"""The current snapshot of a dataset, and the links that make snapshots the unit readers use.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-21

* ``logical_datasets.current_snapshot_id`` says which snapshot a dataset is *at*. Ingestion moves it
  to the snapshot a run sealed or re-confirmed; re-ingesting earlier content moves it back (a
  rollback is just that). It is a composite foreign key, so it can only point at a snapshot of the
  same tenant and dataset.
* ``silver_dataset_outputs.snapshot_id`` records which snapshot an output was built from, so Silver
  can reuse an output for any snapshot it has already processed (not only the latest one) and
  serving can pick the output that matches the current snapshot.
* ``serving_loads.snapshot_id`` records which snapshot ClickHouse currently holds.

Existing databases keep behaving as before: every dataset's latest successful manifest (what the
readers used to pick by time) becomes its snapshot and its current snapshot, and outputs whose input
checksums match a snapshot are linked to it. ``sha256(bytea)`` is built into PostgreSQL 11+, and a
snapshot of one artifact has the fingerprint ``sha256(checksum)`` (see ``ingestion/identity.py``).
"""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

# No percent signs in this file: the SQL is sent through the DB-API without parameters.

UPGRADE_SCHEMA = r"""
ALTER TABLE logical_datasets ADD COLUMN current_snapshot_id UUID;
ALTER TABLE logical_datasets ADD COLUMN current_snapshot_since TIMESTAMPTZ;
ALTER TABLE logical_datasets ADD CONSTRAINT logical_datasets_current_snapshot_fk
    FOREIGN KEY (current_snapshot_id, tenant_uuid, id)
    REFERENCES dataset_snapshots (id, tenant_uuid, logical_dataset_id);

ALTER TABLE silver_dataset_outputs ADD COLUMN snapshot_id UUID REFERENCES dataset_snapshots (id);
CREATE INDEX idx_silver_outputs_snapshot ON silver_dataset_outputs (snapshot_id, published_at DESC)
    WHERE status = 'SUCCESS';

ALTER TABLE serving_loads ADD COLUMN snapshot_id UUID REFERENCES dataset_snapshots (id);
"""

BACKFILL = r"""
CREATE TEMP TABLE _latest_artifact ON COMMIT DROP AS
SELECT DISTINCT ON (d.id)
       t.id AS tenant_uuid, d.id AS dataset_id, a.id AS artifact_id,
       encode(sha256(convert_to(a.content_checksum, 'UTF8')), 'hex') AS fingerprint
FROM ingestion_manifest m
JOIN tenants t ON t.external_id = m.tenant_id
JOIN logical_datasets d ON d.tenant_uuid = t.id AND d.name = m.dataset
JOIN upload_artifacts a ON a.id = m.artifact_id
WHERE m.status = 'SUCCESS'
ORDER BY d.id, m.ingested_at DESC NULLS LAST, m.id DESC;

INSERT INTO dataset_snapshots (tenant_uuid, logical_dataset_id, content_fingerprint)
SELECT tenant_uuid, dataset_id, fingerprint FROM _latest_artifact
ON CONFLICT (logical_dataset_id, content_fingerprint) DO NOTHING;

INSERT INTO snapshot_artifacts (snapshot_id, artifact_id, tenant_uuid, logical_dataset_id)
SELECT s.id, l.artifact_id, l.tenant_uuid, l.dataset_id
FROM _latest_artifact l
JOIN dataset_snapshots s ON s.logical_dataset_id = l.dataset_id AND s.content_fingerprint = l.fingerprint
ON CONFLICT DO NOTHING;

UPDATE logical_datasets d
SET current_snapshot_id = s.id, current_snapshot_since = NOW()
FROM _latest_artifact l
JOIN dataset_snapshots s ON s.logical_dataset_id = l.dataset_id AND s.content_fingerprint = l.fingerprint
WHERE d.id = l.dataset_id AND d.current_snapshot_id IS NULL;

WITH fp AS (
    SELECT o.id,
           encode(sha256(convert_to((
               SELECT string_agg(c, E'\n' ORDER BY c)
               FROM (SELECT DISTINCT jsonb_array_elements_text(o.input_checksums) AS c) x
           ), 'UTF8')), 'hex') AS fingerprint
    FROM silver_dataset_outputs o
    WHERE o.snapshot_id IS NULL
)
UPDATE silver_dataset_outputs o
SET snapshot_id = s.id
FROM fp, tenants t, logical_datasets d, dataset_snapshots s
WHERE fp.id = o.id
  AND t.external_id = o.tenant_id
  AND d.tenant_uuid = t.id AND d.name = o.dataset
  AND s.logical_dataset_id = d.id AND s.content_fingerprint = fp.fingerprint;
"""

DOWNGRADE = r"""
ALTER TABLE serving_loads DROP COLUMN IF EXISTS snapshot_id;
DROP INDEX IF EXISTS idx_silver_outputs_snapshot;
ALTER TABLE silver_dataset_outputs DROP COLUMN IF EXISTS snapshot_id;
ALTER TABLE logical_datasets DROP CONSTRAINT IF EXISTS logical_datasets_current_snapshot_fk;
ALTER TABLE logical_datasets DROP COLUMN IF EXISTS current_snapshot_since;
ALTER TABLE logical_datasets DROP COLUMN IF EXISTS current_snapshot_id;
"""


def upgrade() -> None:
    bind = op.get_bind()
    bind.exec_driver_sql(UPGRADE_SCHEMA)
    bind.exec_driver_sql(BACKFILL)


def downgrade() -> None:
    op.get_bind().exec_driver_sql(DOWNGRADE)
