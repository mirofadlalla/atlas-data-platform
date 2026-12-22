"""Upload a file through the Atlas upload API (a reference client for the three-step flow).

    python scripts/upload_file.py --api http://localhost:8000 --dataset orders orders.csv
    ATLAS_TOKEN=<jwt> python scripts/upload_file.py --dataset orders orders.csv

1. ask the API for an upload (it checks the token, the dataset name, the file type and size);
2. POST the file straight to object storage with the URL and fields it returned;
3. tell the API it is done; it verifies the bytes and registers the file.
"""

import argparse
import hashlib
import os
from pathlib import Path
import sys

import httpx

CHUNK = 1024 * 1024


class UploadFailed(Exception):
    pass


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(CHUNK), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _raise_for(response: httpx.Response, step: str) -> None:
    if response.status_code >= 300:
        try:
            error = response.json()["error"]
            detail = f"{error['code']}: {error['message']}"
        except Exception:
            detail = response.text[:300]
        raise UploadFailed(f"{step} failed ({response.status_code}) {detail}")


def upload_file(api: httpx.Client, token: str, dataset: str, path: Path) -> dict:
    """Run the whole flow; returns the API's completion record."""
    headers = {"Authorization": f"Bearer {token}"}
    created = api.post(
        f"/v1/datasets/{dataset}/uploads",
        headers=headers,
        json={"filename": path.name, "size_bytes": path.stat().st_size, "sha256": sha256_of(path)},
    )
    _raise_for(created, "requesting the upload")
    ticket = created.json()

    with path.open("rb") as handle:   # the file field must come last in the form
        stored = httpx.post(ticket["upload"]["url"], data=ticket["upload"]["fields"], files={"file": (path.name, handle)}, timeout=None)
    _raise_for(stored, "uploading to storage")

    done = api.post(f"/v1/uploads/{ticket['upload_id']}/complete", headers=headers, timeout=None)
    _raise_for(done, "completing the upload")
    return done.json()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("file", type=Path)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--api", default=os.getenv("ATLAS_API_URL", "http://localhost:8000"))
    parser.add_argument("--token", default=os.getenv("ATLAS_TOKEN"))
    args = parser.parse_args()
    if not args.token:
        parser.error("a token is required (--token or ATLAS_TOKEN)")
    try:
        with httpx.Client(base_url=args.api, timeout=30) as api:
            result = upload_file(api, args.token, args.dataset, args.file)
    except UploadFailed as exc:
        print(f"FAILED | {exc}")
        return 1
    note = " (identical content was already known)" if result.get("duplicate") else ""
    print(f"OK | upload {result['upload_id']} | artifact {result['artifact_id']}{note}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
