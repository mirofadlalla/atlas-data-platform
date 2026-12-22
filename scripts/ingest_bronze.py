import argparse # 	استقبال Arguments من Terminal
from datetime import datetime, timezone
import hashlib
import os
from pathlib import Path
import shutil
import sys
from typing import Optional
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import json

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.ingestors.landing import (  # noqa: E402
    FileRejected,
    GateLimits,
    LandedUnit,
    clean_dataset_name,
    convert_to_parquet,
    discover,
    gate_check,
)
from ingestion.profiling.profiler import PROFILE_VERSION, profile_parquet, profile_to_json  # noqa: E402

# Landing zone: <LANDING_DIR>/tenant_id=<id>/<files>  (plain <id>/ folders also work).
# Real uploads land here. The e-commerce demo generator writes elsewhere (examples/ecommerce/landing);
# point ATLAS_LANDING_DIR at it to run the demo.
DATA_DIR = Path(os.getenv("ATLAS_LANDING_DIR", PROJECT_ROOT / "data" / "landing"))
REJECTED_DIR = Path(os.getenv("ATLAS_REJECTED_DIR", DATA_DIR / "rejected"))
TEMP_DIR = PROJECT_ROOT / "data" / "bronze_temp"

BUCKET = os.getenv("ATLAS_LAKE_BUCKET", "atlas-data-lake")
ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")


from init_metadata import (
        ensure_manifest_table,
        finish_ingestion_run,
        get_manifest_record,
        record_manifest,
        record_profile,
        record_run_file,
        start_ingestion_run,
    )
from identity_repository import link_manifest_artifact, register_upload_artifact, snapshot_run


def get_s3_client():
    config = Config(
        signature_version="s3v4",
        s3={"addressing_style": "path"},
        retries={
            "max_attempts": 5,
            "mode": "standard",
        },
        connect_timeout=10,
        read_timeout=60,
    )
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name=os.getenv("S3_REGION", "us-east-1"),
        config=config,
    )


def sha256_file(path: Path) -> str:
    """Compute SHA-256 hex digest for file integrity tracking."""
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def resolve_run_id(explicit_run_id: Optional[str] = None) -> str:
    if explicit_run_id:
        return explicit_run_id
    env_run_id = os.getenv("ATLAS_RUN_ID") or os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
    if env_run_id:
        return env_run_id
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"cli__{ts}_{uuid.uuid4().hex[:8]}"


def ingest_file(
    csv_path: Path,
    tenant_id: str,
    run_id: Optional[str] = None,
    s3_client=None,
    dataset: Optional[str] = None,
    sheet: Optional[str] = None,
    limits: Optional[GateLimits] = None,
) -> str:
    """Ingest one landed file (or one workbook sheet) into Bronze Parquet, returning SUCCESS or SKIPPED.

        Hash the file and check the manifest for a prior success
        Gate the file (type, size, emptiness, archive and column limits)
        Sniff encoding / delimiter, land every text column as text (no type guessing)
        Clean column names, add lineage columns, write ZSTD Parquet
        Upload Parquet to object storage
        Record manifest and the file outcome for this run

    Raises FileRejected when the gate or the parser refuses the file; the manifest
    row is FAILED with the reason.
    """
    csv_path = Path(csv_path)
    dataset = dataset or clean_dataset_name(csv_path.stem)
    unit = LandedUnit(tenant_id=tenant_id, path=csv_path, dataset=dataset, sheet=sheet)
    file_hash = sha256_file(csv_path)

    # What was uploaded is recorded first, whatever happens to it next. The file name is only a label;
    # identity is tenant + dataset + content checksum.
    artifact = register_upload_artifact(
        tenant_id, dataset, csv_path.name, file_hash, csv_path.stat().st_size
    )

    existing = get_manifest_record(tenant_id, dataset, file_hash)
    if existing and existing["status"] == "SUCCESS":
        link_manifest_artifact(existing["id"], artifact.id)   # manifests that predate artifacts
        if run_id:
            record_run_file(
                run_id=run_id,
                manifest_id=existing["id"],
                tenant_id=tenant_id,
                dataset=dataset,
                source_file=csv_path.name,
                checksum=file_hash,
                outcome="SKIPPED",
            )
        print(
            f"SKIPPED | {tenant_id} | {dataset} | "
            "Already recorded in manifest"
        )
        return "SKIPPED"

    ingestion_date = datetime.now(timezone.utc).date().isoformat()
    ingested_at = datetime.now(timezone.utc)

    output_dir = TEMP_DIR / tenant_id / dataset
    output_dir.mkdir(parents=True, exist_ok=True)
    parquet_path = output_dir / f"{dataset}-{file_hash}.parquet"

    # Hive-style partitioning for the object keys.
    object_key = (
        f"bronze/tenant_id={tenant_id}/"
        f"dataset={dataset}/"
        f"ingestion_date={ingestion_date}/"
        f"{parquet_path.name}"
    )

    try:
        active_limits = limits or GateLimits.from_env()
        gate_check(csv_path, active_limits)
        converted = convert_to_parquet(unit, parquet_path, ingested_at, active_limits)
        row_count = converted.row_count

        parquet_size = parquet_path.stat().st_size
        parquet_hash = sha256_file(parquet_path)

        client = s3_client or get_s3_client()
        client.upload_file(
            str(parquet_path),
            BUCKET,
            object_key,
        )

        manifest_id = record_manifest(
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=csv_path.name,
            checksum=file_hash,
            status="SUCCESS",
            row_count=row_count,
            s3_key=object_key,
            ingested_at=ingested_at,
            file_size_bytes=parquet_size,
            parquet_checksum=parquet_hash,
            artifact_id=artifact.id,
        )

        if run_id:
            record_run_file(
                run_id=run_id,
                manifest_id=manifest_id,
                tenant_id=tenant_id,
                dataset=dataset,
                source_file=csv_path.name,
                checksum=file_hash,
                outcome="SUCCESS",
            )

        print(
            f"SUCCESS | {tenant_id} | {dataset} | "
            f"{row_count} rows | {converted.source_format} | Manifest recorded"
        )
        profile_landed_file(parquet_path, tenant_id, dataset, manifest_id, file_hash)
        return "SUCCESS"

    except Exception as exc:
        parquet_path.unlink(missing_ok=True)
        error_msg = (
            f"REJECTED: {exc.reason}" if isinstance(exc, FileRejected) else str(exc)
        )[:4000]
        manifest_id = record_manifest(
            tenant_id=tenant_id,
            dataset=dataset,
            source_file=csv_path.name,
            checksum=file_hash,
            status="FAILED",
            s3_key=object_key,
            error_message=error_msg,
            artifact_id=artifact.id,
        )
        if run_id:
            record_run_file(
                run_id=run_id,
                manifest_id=manifest_id,
                tenant_id=tenant_id,
                dataset=dataset,
                source_file=csv_path.name,
                checksum=file_hash,
                outcome="FAILED",
                error_message=error_msg,
            )
        raise


def profile_landed_file(parquet_path: Path, tenant_id: str, dataset: str, manifest_id, source_checksum: str) -> None:
    """Profile a landed file and store the result. Best effort: a profiling problem never fails ingestion.

    Set ATLAS_PROFILE=0 to skip.
    """
    if os.getenv("ATLAS_PROFILE", "1") == "0":
        return
    try:
        profile = profile_parquet(parquet_path, tenant_id, dataset)
        record_profile(
            tenant_id=tenant_id,
            dataset=dataset,
            manifest_id=manifest_id,
            source_checksum=source_checksum,
            profile_version=PROFILE_VERSION,
            row_count=profile["row_count"],
            column_count=profile["column_count"],
            profile_json=profile_to_json(profile),
        )
        print(f"PROFILED | {tenant_id} | {dataset} | {profile['column_count']} columns")
    except Exception as exc:  # noqa: BLE001
        print(f"WARN | {tenant_id} | {dataset} | profiling skipped: {str(exc)[:300]}")


def quarantine_rejected_file(path: Path, tenant_id: str, reason: str, rejected_dir: Path) -> Path:
    """Move a refused file to ``rejected/<tenant>/`` with a ``.reason.json`` beside it."""
    target_dir = rejected_dir / tenant_id
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / path.name
    if target.exists():
        target = target_dir / f"{uuid.uuid4().hex[:8]}_{path.name}"
    shutil.move(str(path), str(target))
    Path(str(target) + ".reason.json").write_text(
        json.dumps(
            {
                "tenant_id": tenant_id,
                "file": path.name,
                "reason": reason,
                "rejected_at": datetime.now(timezone.utc).isoformat(),
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    return target


def ensure_bucket_exists(client, bucket_name: str):
    try:
        client.head_bucket(Bucket=bucket_name)
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchBucket", "NotFound"}:
            client.create_bucket(Bucket=bucket_name)
            print(f"Created S3 bucket: {bucket_name}")
        else:
            raise


def no_files_message(data_dir: Path) -> str:
    return (
        f"No ingestible files found in the landing zone: {data_dir}. "
        "Upload files as <landing>/tenant_id=<id>/<file> (or set ATLAS_LANDING_DIR)."
    )


def main(run_id: Optional[str] = None, data_dir: Optional[Path] = None) -> str:
    data_dir = Path(data_dir) if data_dir else DATA_DIR
    if not data_dir.exists():
        raise FileNotFoundError(f"Landing directory not found: {data_dir}")
    rejected_dir = Path(os.getenv("ATLAS_REJECTED_DIR", data_dir / "rejected"))

    active_run_id = resolve_run_id(run_id)
    client = get_s3_client()

    ensure_manifest_table()
    ensure_bucket_exists(client, BUCKET)

    limits = GateLimits.from_env()
    discovered = list(discover(data_dir, limits))

    start_ingestion_run(
        run_id=active_run_id,
        dag_id=os.getenv("AIRFLOW_CTX_DAG_ID"),
        expected_file_count=len(discovered),
    )

    if not discovered:
        # An empty landing zone must not flow through Bronze/Silver/serving as a "successful" run.
        message = no_files_message(data_dir)
        finish_ingestion_run(
            run_id=active_run_id,
            status="FAILED",
            expected_file_count=0,
            error_summary=message,
        )
        print(f"\nIngestion failed (FAILED): {message} | run_id={active_run_id}")
        raise SystemExit(1)

    failures = []
    rejected = {}  # path -> (tenant_id, [reasons])
    processed = 0

    for unit in discovered:
        try:
            ingest_file(
                unit.path,
                unit.tenant_id,
                run_id=active_run_id,
                s3_client=client,
                dataset=unit.dataset,
                sheet=unit.sheet,
                limits=limits,
            )
            processed += 1
        except Exception as exc:
            failures.append(
                {
                    "tenant": unit.tenant_id,
                    "dataset": unit.dataset,
                    "error": exc.reason if isinstance(exc, FileRejected) else str(exc),
                }
            )
            if isinstance(exc, FileRejected):
                rejected.setdefault(unit.path, (unit.tenant_id, []))[1].append(
                    f"{unit.dataset}: {exc.reason}"
                )
            print(f"FAILED | {unit.tenant_id} | {unit.dataset} | {exc}")

    # Seal one snapshot per dataset from what this run ingested or confirmed.
    try:
        for snap in snapshot_run(active_run_id):
            print(
                f"SNAPSHOT | {snap.id} | {'created' if snap.created else 'unchanged'} | "
                f"{len(snap.artifact_ids)} artifact(s)"
            )
    except Exception as exc:
        failures.append({"tenant": "*", "dataset": "*", "error": f"snapshot creation failed: {exc}"})
        print(f"FAILED | snapshot creation | {exc}")

    # Move refused files only after every unit of a workbook has been tried.
    for path, (tenant_id, reasons) in rejected.items():
        moved = quarantine_rejected_file(path, tenant_id, "; ".join(reasons), rejected_dir)
        print(f"REJECTED | {tenant_id} | moved to {moved}")

    if failures:
        run_status = "PARTIAL_FAILURE" if processed > 0 else "FAILED"
        finish_ingestion_run(
            run_id=active_run_id,
            status=run_status,
            expected_file_count=len(discovered),
            error_summary=f"{len(failures)} file(s) failed during ingestion",
        )
        print(f"\nIngestion failed ({run_status}): {len(failures)} file(s) | run_id={active_run_id}")
        for failure in failures:
            print(failure)
        raise SystemExit(1)

    finish_ingestion_run(
        run_id=active_run_id,
        status="SUCCESS",
        expected_file_count=len(discovered),
    )
    print(f"\nBronze ingestion completed successfully. run_id={active_run_id}")
    return active_run_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest landed files (CSV, TSV, Excel, JSON, Parquet) into Bronze Parquet.")
    parser.add_argument("--run-id", default=None, help="Explicit ingestion run_id.")
    parser.add_argument("--landing-dir", default=None, help="Landing zone root (default: ATLAS_LANDING_DIR).")
    args = parser.parse_args()
    main(run_id=args.run_id, data_dir=args.landing_dir)
