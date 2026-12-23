"""Tenant, logical dataset, upload artifact and snapshot records (see migrations/versions/0002).

The vocabulary, and which one is the source of truth for what:

* **tenant**           stable UUID; ``external_id`` is the name used by the landing folder / auth layer.
* **logical dataset**  what the tenant calls it ("orders"), unique per tenant. Not a file name.
* **artifact**         one uploaded file, identified by tenant + dataset + content checksum.
                       ``display_filename`` is only a label: renaming a file changes nothing.
* **snapshot**         an immutable set of artifacts of one logical dataset, identified by a
                       fingerprint of their checksums. Re-ingesting the same content yields the
                       same snapshot.

Every function is idempotent and runs in one transaction.
"""

from dataclasses import dataclass
from pathlib import Path
import sys
from typing import Dict, List, Optional, Sequence, Tuple

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.identity import fingerprint_checksums  # noqa: E402,F401  (re-exported: callers use it from here)
from init_metadata import get_connection  # noqa: E402


@dataclass(frozen=True)
class Artifact:
    id: str
    tenant_uuid: str
    logical_dataset_id: str
    created: bool


@dataclass(frozen=True)
class Snapshot:
    id: str
    tenant_uuid: str
    logical_dataset_id: str
    fingerprint: str
    artifact_ids: Tuple[str, ...]
    created: bool


def _ensure_dataset(cur, tenant_external_id: str, dataset: str, display_name: Optional[str] = None) -> Tuple[str, str]:
    """``(tenant_uuid, logical_dataset_id)``, creating either when missing."""
    cur.execute(
        """
        INSERT INTO tenants (external_id, display_name) VALUES (%s, %s)
        ON CONFLICT (external_id) DO UPDATE SET external_id = EXCLUDED.external_id
        RETURNING id
        """,
        (tenant_external_id, display_name),
    )
    tenant_uuid = cur.fetchone()[0]
    cur.execute(
        """
        INSERT INTO logical_datasets (tenant_uuid, name) VALUES (%s, %s)
        ON CONFLICT (tenant_uuid, name) DO UPDATE SET name = EXCLUDED.name
        RETURNING id
        """,
        (tenant_uuid, dataset),
    )
    return str(tenant_uuid), str(cur.fetchone()[0])


def get_or_create_tenant(external_id: str, display_name: Optional[str] = None) -> str:
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO tenants (external_id, display_name) VALUES (%s, %s)
            ON CONFLICT (external_id) DO UPDATE SET external_id = EXCLUDED.external_id
            RETURNING id
            """,
            (external_id, display_name),
        )
        return str(cur.fetchone()[0])


def _upsert_artifact(
    cur, tenant_uuid, dataset_id, display_filename, content_checksum, size_bytes, media_type, storage_key, uploaded_by
) -> Artifact:
    cur.execute(
        """
        INSERT INTO upload_artifacts (
            tenant_uuid, logical_dataset_id, display_filename, content_checksum,
            size_bytes, media_type, storage_key, uploaded_by
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (tenant_uuid, logical_dataset_id, content_checksum) DO UPDATE SET
            size_bytes = COALESCE(upload_artifacts.size_bytes, EXCLUDED.size_bytes),
            storage_key = COALESCE(upload_artifacts.storage_key, EXCLUDED.storage_key),
            media_type = COALESCE(upload_artifacts.media_type, EXCLUDED.media_type)
        RETURNING id, (xmax = 0) AS created
        """,
        (str(tenant_uuid), str(dataset_id), display_filename, content_checksum, size_bytes, media_type, storage_key, uploaded_by),
    )
    artifact_id, created = cur.fetchone()
    return Artifact(str(artifact_id), str(tenant_uuid), str(dataset_id), bool(created))


def register_upload_artifact(
    tenant_external_id: str,
    dataset: str,
    display_filename: str,
    content_checksum: str,
    size_bytes: Optional[int] = None,
    *,
    media_type: Optional[str] = None,
    storage_key: Optional[str] = None,
    uploaded_by: Optional[str] = None,
) -> Artifact:
    """Record an uploaded file. The same content for the same tenant and dataset is the same artifact,
    whatever it is called; the first display name seen is kept."""
    with get_connection() as conn, conn.cursor() as cur:
        tenant_uuid, dataset_id = _ensure_dataset(cur, tenant_external_id, dataset)
        return _upsert_artifact(
            cur, tenant_uuid, dataset_id, display_filename, content_checksum, size_bytes, media_type, storage_key, uploaded_by
        )


def ensure_logical_dataset(cur, tenant_uuid: str, name: str) -> str:
    """Logical dataset id for a tenant that is already known by UUID (the upload API's case)."""
    cur.execute(
        """
        INSERT INTO logical_datasets (tenant_uuid, name) VALUES (%s, %s)
        ON CONFLICT (tenant_uuid, name) DO UPDATE SET name = EXCLUDED.name
        RETURNING id
        """,
        (str(tenant_uuid), name),
    )
    return str(cur.fetchone()[0])


def register_artifact_in_transaction(
    cur,
    tenant_uuid: str,
    dataset_id: str,
    display_filename: str,
    content_checksum: str,
    size_bytes: Optional[int],
    *,
    media_type: Optional[str] = None,
    storage_key: Optional[str] = None,
    uploaded_by: Optional[str] = None,
) -> Artifact:
    """Same as :func:`register_upload_artifact`, inside the caller's transaction."""
    return _upsert_artifact(
        cur, tenant_uuid, dataset_id, display_filename, content_checksum, size_bytes, media_type, storage_key, uploaded_by
    )


def link_manifest_artifact(manifest_id: int, artifact_id: str) -> None:
    """Attach an artifact to a manifest row that predates artifacts (never overwrites an existing link)."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE ingestion_manifest SET artifact_id = %s WHERE id = %s AND artifact_id IS NULL",
            (artifact_id, manifest_id),
        )


def create_snapshot(
    tenant_external_id: str,
    dataset: str,
    artifact_ids: Sequence[str],
    ingestion_run_id: Optional[str] = None,
) -> Snapshot:
    """Seal a snapshot of ``artifact_ids``. The same set of contents returns the existing snapshot.

    Raises ValueError if any artifact belongs to another tenant or dataset (the database enforces
    this too, with composite foreign keys).
    """
    wanted = sorted(set(str(a) for a in artifact_ids))
    if not wanted:
        raise ValueError("A snapshot needs at least one artifact")
    with get_connection() as conn, conn.cursor() as cur:
        tenant_uuid, dataset_id = _ensure_dataset(cur, tenant_external_id, dataset)
        cur.execute(
            """
            SELECT id, content_checksum FROM upload_artifacts
            WHERE id = ANY(%s::uuid[]) AND tenant_uuid = %s AND logical_dataset_id = %s
            """,
            (wanted, tenant_uuid, dataset_id),
        )
        found = {str(r[0]): r[1] for r in cur.fetchall()}
        if set(found) != set(wanted):
            raise ValueError(
                f"Artifacts {sorted(set(wanted) - set(found))} do not belong to {tenant_external_id}/{dataset}"
            )
        fingerprint = fingerprint_checksums(found.values())
        cur.execute(
            """
            INSERT INTO dataset_snapshots (tenant_uuid, logical_dataset_id, content_fingerprint, ingestion_run_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (logical_dataset_id, content_fingerprint) DO NOTHING
            RETURNING id
            """,
            (tenant_uuid, dataset_id, fingerprint, ingestion_run_id),
        )
        row = cur.fetchone()
        created = row is not None
        if created:
            snapshot_id = str(row[0])
            cur.executemany(
                "INSERT INTO snapshot_artifacts (snapshot_id, artifact_id, tenant_uuid, logical_dataset_id) "
                "VALUES (%s, %s, %s, %s)",
                [(snapshot_id, a, tenant_uuid, dataset_id) for a in wanted],
            )
        else:
            cur.execute(
                "SELECT id FROM dataset_snapshots WHERE logical_dataset_id = %s AND content_fingerprint = %s",
                (dataset_id, fingerprint),
            )
            snapshot_id = str(cur.fetchone()[0])
        return Snapshot(snapshot_id, tenant_uuid, dataset_id, fingerprint, tuple(wanted), created)


def activate_snapshot(snapshot_id: str) -> None:
    """Make this snapshot the one its dataset is currently at.

    Re-ingesting earlier content returns that earlier snapshot, so activating it again is how a dataset
    goes back; no history is rewritten, only the pointer moves.
    """
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            UPDATE logical_datasets d
            SET current_snapshot_id = s.id, current_snapshot_since = NOW()
            FROM dataset_snapshots s
            WHERE s.id = %s AND d.id = s.logical_dataset_id AND d.tenant_uuid = s.tenant_uuid
            """,
            (snapshot_id,),
        )


def snapshot_run(ingestion_run_id: str) -> List[Snapshot]:
    """Seal one snapshot per (tenant, dataset) from the files this run ingested or confirmed, and make it current.

    A dataset none of whose files were ingested or confirmed in this run (for instance its new file was
    refused) keeps the snapshot it already had.

    A new file for a dataset replaces the previous one (that is how Bronze/Silver treat it today), so
    a snapshot holds the artifacts of one run, not the dataset's whole history.
    """
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT m.tenant_id, m.dataset, m.artifact_id
            FROM ingestion_run_files rf
            JOIN ingestion_manifest m ON m.id = rf.manifest_id
            WHERE rf.run_id = %s AND rf.outcome IN ('SUCCESS', 'SKIPPED') AND m.artifact_id IS NOT NULL
            ORDER BY m.tenant_id, m.dataset
            """,
            (ingestion_run_id,),
        )
        grouped: Dict[Tuple[str, str], List[str]] = {}
        for tenant, dataset, artifact_id in cur.fetchall():
            grouped.setdefault((tenant, dataset), []).append(str(artifact_id))
    snapshots = [create_snapshot(t, d, ids, ingestion_run_id) for (t, d), ids in sorted(grouped.items())]
    for snapshot in snapshots:
        activate_snapshot(snapshot.id)
    return snapshots
