"""Metadata-driven manifest and S3 parity verification CLI."""

import argparse
import os
from pathlib import Path
import sys
from typing import Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from quality.bronze.config import ValidationConfig  # noqa: E402
from quality.bronze.manifest_repository import ManifestRepository  # noqa: E402
from quality.bronze.s3_storage import S3Storage  # noqa: E402


def main(run_id: Optional[str] = None) -> None:
    config = ValidationConfig.from_env()
    repo = ManifestRepository(config=config)
    s3 = S3Storage(config=config)

    target_run_id = (
        run_id
        or os.getenv("ATLAS_RUN_ID")
        or os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
        or repo.get_latest_run_id()
    )
    if not target_run_id:
        raise RuntimeError("No ingestion runs found in ingestion_runs.")

    run_record = repo.get_ingestion_run(target_run_id)
    if run_record is None:
        raise RuntimeError(f"Ingestion run '{target_run_id}' not found.")

    expected_files = repo.get_expected_files_for_run(target_run_id)
    if not expected_files:
        raise RuntimeError(f"No manifest entries registered for run '{target_run_id}'.")

    failed_files = [
        f for f in expected_files if f.outcome == "FAILED" or f.manifest_status != "SUCCESS"
    ]
    successful_files = [
        f for f in expected_files if f.outcome in {"SUCCESS", "SKIPPED"} and f.manifest_status == "SUCCESS"
    ]
    total_rows = sum(f.row_count or 0 for f in successful_files)

    print(f"Run ID          : {target_run_id}")
    print(f"Run Status      : {run_record.status}")
    print(f"Successful files: {len(successful_files)}")
    print(f"Total rows      : {total_rows}")
    print(f"Failed files    : {len(failed_files)}")

    if failed_files:
        raise RuntimeError(f"Found {len(failed_files)} failed file(s) in run '{target_run_id}'")

    prefixes = {
        f.s3_key.rsplit("/", 1)[0] + "/"
        for f in successful_files
        if f.s3_key and "/" in f.s3_key
    }
    objects = s3.list_objects(prefixes)

    for rec in successful_files:
        if not rec.s3_key:
            raise RuntimeError(f"Missing s3_key for {rec.tenant_id}/{rec.dataset}")
        obj = objects.get(rec.s3_key)
        if obj is None:
            raise RuntimeError(f"Missing S3 object for {rec.tenant_id}/{rec.dataset}: {rec.s3_key}")
        if rec.file_size_bytes is not None and obj.size != rec.file_size_bytes:
            raise RuntimeError(
                f"Size mismatch for {rec.s3_key}: S3={obj.size}, manifest={rec.file_size_bytes}"
            )
        if rec.row_count is None or (rec.row_count == 0 and not config.allow_empty_datasets):
            raise RuntimeError(
                f"Invalid row_count={rec.row_count} for {rec.tenant_id}/{rec.dataset}"
            )

    print("S3 object parity: VERIFIED")
    print("MANIFEST VALIDATION: SUCCESS")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Verify Bronze manifest parity for an ingestion run.")
    parser.add_argument("--run-id", default=None, help="Ingestion run_id to verify.")
    args = parser.parse_args()
    main(run_id=args.run_id)
