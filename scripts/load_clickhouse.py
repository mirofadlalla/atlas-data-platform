"""Load Silver into ClickHouse for one tenant or all, then rebuild the generic Gold and access grants.

    python scripts/load_clickhouse.py --tenant tenant_001 [--force]
    python scripts/load_clickhouse.py --all-tenants

Only datasets with an approved contract and a successful Silver output are loaded; the rest are
reported as HELD. Needs CLICKHOUSE_PASSWORD and ATLAS_AGENT_SECRET (per-tenant agent passwords
are derived from it). Exits non-zero if any dataset failed to load.
"""

import argparse
import os
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from init_metadata import (  # noqa: E402
    get_approved_contract,
    get_last_serving_load,
    get_latest_success_manifests,
    list_tenants,
    record_serving_load,
)
from quality.bronze.manifest_repository import ManifestRepository  # noqa: E402
from quality.bronze.s3_storage import S3Storage  # noqa: E402
from serving.clickhouse_client import ClickHouseClient  # noqa: E402
from serving.loader import ServingLoader, make_silver_reader  # noqa: E402
from transform.silver.config import SilverConfig  # noqa: E402
from transform.silver.schema_registry import SilverMetadataRepository  # noqa: E402


class PostgresLoadLog:
    def get_last(self, tenant_id, dataset):
        return get_last_serving_load(tenant_id, dataset)

    def record(self, **kwargs):
        record_serving_load(**kwargs)


def build_loader() -> ServingLoader:
    config = SilverConfig.from_env()
    val_cfg = config.to_validation_config()
    manifest_repo = ManifestRepository(config=val_cfg)
    silver_repo = SilverMetadataRepository(manifest_repo=manifest_repo, config=config)
    s3 = S3Storage(config=val_cfg)

    def contract_provider(tenant, dataset):
        row = get_approved_contract(tenant, dataset)
        return row["contract"] if row else None

    return ServingLoader(
        ch=ClickHouseClient.admin_from_env(),
        contract_provider=contract_provider,
        output_provider=silver_repo.get_previous_successful_output,
        silver_reader=make_silver_reader(s3),
        load_log=PostgresLoadLog(),
        agent_secret=os.environ["ATLAS_AGENT_SECRET"],
        definer=os.getenv("CLICKHOUSE_USER", "atlas"),
        include_pii_user=os.getenv("ATLAS_CREATE_PII_USER", "0") == "1",
    )


def main(tenants, force: bool) -> int:
    loader = build_loader()
    failed = False
    for tenant in tenants:
        datasets = [m["dataset"] for m in get_latest_success_manifests(tenant)]
        report = loader.load_tenant(tenant, datasets, force=force)
        print(f"{tenant} -> {report.database}: {len(report.rollups)} rollups, {len(report.views)} join views")
        for d in report.datasets:
            print(f"  {d.status:<8} {d.dataset:<24} {d.rows:>9} rows  {d.detail}")
        failed = failed or report.failed
    return 1 if failed else 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load Silver into ClickHouse.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--tenant")
    group.add_argument("--all-tenants", action="store_true")
    parser.add_argument("--force", action="store_true", help="Reload even when nothing changed.")
    args = parser.parse_args()
    raise SystemExit(main(list_tenants() if args.all_tenants else [args.tenant], args.force))
