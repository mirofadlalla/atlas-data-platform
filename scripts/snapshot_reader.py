"""What is a dataset's data right now? The one place that answers it, for every reader.

A dataset is *at* a snapshot (``logical_datasets.current_snapshot_id``, moved by ingestion). Classification,
contracts, the catalog and serving all start from that snapshot instead of each choosing "the latest file
by time", so they cannot disagree about which data they are talking about, and going back to earlier
content moves all of them together.

Silver keeps one published version per dataset (it replaces the files in place), so the only Silver output
whose files still exist is the latest one. ``serving_output`` therefore returns that output and says whether
it was built from the dataset's current snapshot (``stale`` when it was not), instead of pretending an
older snapshot's output can still be read.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

from init_metadata import get_connection, get_last_serving_load


@dataclass(frozen=True)
class CurrentDataset:
    tenant_id: str
    dataset: str
    snapshot_id: str
    fingerprint: str
    artifact_ids: Tuple[str, ...]
    since: Optional[datetime]


def list_current_datasets(tenant_id: str) -> List[CurrentDataset]:
    """Every dataset of a tenant that has a current snapshot, by name."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT d.name, s.id::text, s.content_fingerprint, d.current_snapshot_since,
                   array_agg(sa.artifact_id::text ORDER BY sa.artifact_id)
            FROM tenants t
            JOIN logical_datasets d ON d.tenant_uuid = t.id
            JOIN dataset_snapshots s ON s.id = d.current_snapshot_id
            JOIN snapshot_artifacts sa ON sa.snapshot_id = s.id
            WHERE t.external_id = %s
            GROUP BY d.name, s.id, s.content_fingerprint, d.current_snapshot_since
            ORDER BY d.name
            """,
            (tenant_id,),
        )
        return [CurrentDataset(tenant_id, name, sid, fp, tuple(arts), since) for name, sid, fp, since, arts in cur.fetchall()]


def get_current_dataset(tenant_id: str, dataset: str) -> Optional[CurrentDataset]:
    return next((c for c in list_current_datasets(tenant_id) if c.dataset == dataset), None)


def current_manifests(tenant_id: str) -> List[Dict[str, Any]]:
    """``[{id, dataset, s3_key, checksum, snapshot_id}]``: the Bronze file of each dataset's current snapshot.

    Same shape the readers used to get from "latest successful manifest". If a snapshot ever holds several
    files, the most recently ingested of them is returned.
    """
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (d.name) m.id, d.name, m.s3_key, m.checksum, s.id::text
            FROM tenants t
            JOIN logical_datasets d ON d.tenant_uuid = t.id
            JOIN dataset_snapshots s ON s.id = d.current_snapshot_id
            JOIN snapshot_artifacts sa ON sa.snapshot_id = s.id
            JOIN ingestion_manifest m
              ON m.artifact_id = sa.artifact_id AND m.tenant_id = t.external_id AND m.dataset = d.name
            WHERE t.external_id = %s AND m.status = 'SUCCESS'
            ORDER BY d.name, m.ingested_at DESC NULLS LAST, m.id DESC
            """,
            (tenant_id,),
        )
        return [{"id": r[0], "dataset": r[1], "s3_key": r[2], "checksum": r[3], "snapshot_id": r[4]} for r in cur.fetchall()]


def profile_for_snapshot(snapshot_id: str) -> Optional[Dict[str, Any]]:
    """The profile of the file(s) in a snapshot (the newest one if there are several)."""
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT p.profile_json
            FROM dataset_profiles p
            JOIN ingestion_manifest m ON m.id = p.manifest_id
            JOIN snapshot_artifacts sa ON sa.artifact_id = m.artifact_id
            WHERE sa.snapshot_id = %s::uuid
            ORDER BY p.profiled_at DESC, p.id DESC
            LIMIT 1
            """,
            (snapshot_id,),
        )
        row = cur.fetchone()
    return row[0] if row else None


def current_profile(tenant_id: str, dataset: str) -> Optional[Dict[str, Any]]:
    current = get_current_dataset(tenant_id, dataset)
    return profile_for_snapshot(current.snapshot_id) if current else None


def serving_output(silver_repo, tenant_id: str, dataset: str) -> Optional[Dict[str, Any]]:
    """The Silver output to serve, with ``current_snapshot_id`` and ``stale`` added.

    ``stale`` is True when the published Silver data was not built from the dataset's current snapshot
    (Silver has not processed it yet, or was told to skip it), or when it is not linked to any snapshot.
    """
    output = silver_repo.get_previous_successful_output(tenant_id, dataset)
    if output is None:
        return None
    current = get_current_dataset(tenant_id, dataset)
    output = dict(output)
    output["current_snapshot_id"] = current.snapshot_id if current else None
    output["stale"] = bool(current and output.get("snapshot_id") != current.snapshot_id)
    return output


def evaluation_output(silver_repo, tenant_id: str, dataset: str) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """``(output, problem)``: the Silver output to compare ClickHouse against, or why that is not meaningful.
    ``(None, None)`` means there is no published output at all.

    Evaluation compares what ClickHouse answers with what the Silver files contain, so they must be the
    same data. If ClickHouse holds a different snapshot than the published Silver, a comparison would
    report differences that are not defects.
    """
    output = silver_repo.get_previous_successful_output(tenant_id, dataset)
    if output is None:
        return None, None      # nothing published: nothing to compare, and nothing wrong
    load = get_last_serving_load(tenant_id, dataset)
    if load is not None and load.get("snapshot_id") != output.get("snapshot_id"):
        return None, (
            f"ClickHouse holds snapshot {load.get('snapshot_id')} but Silver now holds {output.get('snapshot_id')}; "
            "reload the tenant before evaluating"
        )
    return output, None
