"""Bring completed uploads into the landing zone so ingestion can pick them up.

    python scripts/stage_uploads.py

First task of the Bronze DAG. It closes upload sessions whose window has passed (deleting what they
left in S3), then copies the newest completed upload of each dataset to
``<landing>/tenant_id=<id>/<dataset><extension>``. Files placed in the landing zone by hand keep working.
"""

import os
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for p in (PROJECT_ROOT, PROJECT_ROOT / "scripts"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from ingestion.uploads.storage import UploadStorage, UploadStorageSettings  # noqa: E402
from init_metadata import ensure_manifest_table  # noqa: E402
from upload_sessions import UploadPolicy, expire_stale_sessions, stage_completed_uploads  # noqa: E402

LANDING_DIR = Path(os.getenv("ATLAS_LANDING_DIR", PROJECT_ROOT / "data" / "landing"))


def main(landing_dir: Path = None, storage: UploadStorage = None) -> int:
    landing_dir = landing_dir or LANDING_DIR
    storage = storage or UploadStorage(UploadStorageSettings.from_env())
    ensure_manifest_table()

    expired = expire_stale_sessions(storage, UploadPolicy.from_env())
    if expired:
        print(f"EXPIRED | {expired} upload session(s) were never completed")
    staged = stage_completed_uploads(storage, landing_dir)
    for item in staged:
        print(f"STAGED | {item['tenant']} | {item['dataset']} | {item['path']}")
    print(f"{len(staged)} upload(s) staged into {landing_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
