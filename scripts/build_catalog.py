"""Build and store a tenant's semantic catalog from approved contracts and profiles.

    python scripts/build_catalog.py --tenant tenant_001 [--overrides catalog_edits.json] [--print]
    python scripts/build_catalog.py --all-tenants

``catalog_edits.json`` lets a person correct descriptions and synonyms:
``{"<dataset>": {"description": "...", "columns": {"<column>": {"description": "...", "synonyms": ["..."]}}}}``
A new catalog version is stored only when the contracts or edits changed.
"""

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Dict, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from snapshot_reader import current_profile, list_current_datasets  # noqa: E402
from init_metadata import (  # noqa: E402
    get_approved_contract,
    get_last_serving_load,
    get_latest_catalog,
    list_tenants,
    record_catalog,
)
from serving.catalog import build_catalog  # noqa: E402


def build_and_store(tenant_id: str, overrides: Optional[Dict[str, Any]] = None) -> Optional[Dict[str, Any]]:
    datasets = [c.dataset for c in list_current_datasets(tenant_id)]
    contracts, profiles, loads = {}, {}, {}
    for ds in datasets:
        row = get_approved_contract(tenant_id, ds)
        if row is None:
            continue
        contracts[ds] = row["contract"]
        profiles[ds] = current_profile(tenant_id, ds) or {}
        load = get_last_serving_load(tenant_id, ds)
        if load:
            loads[ds] = {"row_count": load["row_count"], "loaded_at": load["loaded_at"].isoformat(),
                         "snapshot_id": load.get("snapshot_id")}
    if not contracts:
        print(f"{tenant_id}: no approved contracts yet; catalog not built")
        return None
    catalog = build_catalog(tenant_id, contracts, profiles, loads, overrides)
    version = record_catalog(tenant_id, catalog["fingerprint"], json.dumps(catalog, ensure_ascii=False, default=str))
    print(f"{tenant_id}: catalog v{version} | {len(catalog['datasets'])} datasets | "
          f"{len(catalog['relationships'])} joins | {len(catalog['metrics'])} metrics")
    return catalog


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build a tenant's semantic catalog.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--tenant")
    group.add_argument("--all-tenants", action="store_true")
    parser.add_argument("--overrides", help="JSON file of description/synonym edits")
    parser.add_argument("--print", dest="show", action="store_true")
    args = parser.parse_args()

    edits = json.loads(Path(args.overrides).read_text(encoding="utf-8")) if args.overrides else None
    for tenant in (list_tenants() if args.all_tenants else [args.tenant]):
        result = build_and_store(tenant, edits)
        if args.show and result:
            print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
