"""Classify a tenant's Bronze datasets: column roles, primary keys, relationships, fact/dimension.

Usage: python scripts/classify_bronze.py --tenant tenant_001 [--print]

Reads the latest SUCCESS Bronze file and stored profile of every dataset of the tenant,
runs the classifier, and stores the result as the tenant's next inference version.
"""

import argparse
import json
from pathlib import Path
import sys
import tempfile

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.classification.classifier import CLASSIFIER_VERSION, DatasetInput, classify_tenant  # noqa: E402
from ingestion.profiling.profiler import profile_parquet  # noqa: E402
from ingest_bronze import BUCKET, get_s3_client  # noqa: E402
from snapshot_reader import current_manifests, current_profile  # noqa: E402
from init_metadata import (  # noqa: E402
    record_inference,
)


def main(tenant_id: str, show: bool = False) -> int:
    manifests = current_manifests(tenant_id)   # the Bronze file of each dataset's current snapshot
    if not manifests:
        raise SystemExit(f"No successful Bronze datasets found for tenant '{tenant_id}'")

    client = get_s3_client()
    with tempfile.TemporaryDirectory(prefix="atlas_classify_") as tmp:
        datasets = {}
        for m in manifests:
            local = Path(tmp) / f"{m['dataset']}.parquet"
            client.download_file(BUCKET, m["s3_key"], str(local))
            profile = current_profile(tenant_id, m["dataset"])
            if profile is None:  # file landed before profiling existed, or profiling was skipped
                profile = profile_parquet(local, tenant_id, m["dataset"])
            datasets[m["dataset"]] = DatasetInput(path=local, profile=profile)

        inference = classify_tenant(tenant_id, datasets)

    version = record_inference(tenant_id, CLASSIFIER_VERSION, json.dumps(inference, ensure_ascii=False, default=str))
    print(
        f"Tenant {tenant_id}: inference v{version} | {len(inference['datasets'])} datasets | "
        f"{len(inference['relationships'])} relationships | {len(inference['review_queue'])} columns to review"
    )
    if show:
        print(json.dumps(inference, ensure_ascii=False, indent=2, default=str))
    return version


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Classify Bronze datasets for a tenant.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--tenant")
    group.add_argument("--all-tenants", action="store_true")
    parser.add_argument("--print", dest="show", action="store_true")
    args = parser.parse_args()
    if args.all_tenants:
        from init_metadata import list_tenants  # noqa: E402

        for tenant in list_tenants():
            main(tenant, args.show)
    else:
        main(args.tenant, args.show)
