"""Pure identity helpers shared by ingestion, Silver and the readers (no database, no heavy imports)."""

import hashlib
from typing import Iterable


def fingerprint_checksums(checksums: Iterable[str]) -> str:
    """Order-independent fingerprint of a set of content checksums: the identity of a snapshot.

    For one artifact this is ``sha256(checksum)``; migration 0004 relies on that to backfill snapshots in SQL.
    """
    return hashlib.sha256("\n".join(sorted(set(checksums))).encode("utf-8")).hexdigest()
