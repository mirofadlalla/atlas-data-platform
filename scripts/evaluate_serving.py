"""Evaluate a tenant's served data: generated questions answered from ClickHouse vs independent SQL on Silver.

    python scripts/evaluate_serving.py --tenant tenant_001 [--min-accuracy 1.0]
    python scripts/evaluate_serving.py --all-tenants

Reports accuracy per tenant. With --min-accuracy, exits non-zero when a tenant falls below it
(default 0: report only). Run on every contract change; wrong inferred semantics show up here.
"""

import argparse
import json
from pathlib import Path
import sys
import tempfile

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import duckdb  # noqa: E402

from init_metadata import get_latest_catalog, list_tenants  # noqa: E402
from quality.bronze.manifest_repository import ManifestRepository  # noqa: E402
from quality.bronze.s3_storage import S3Storage  # noqa: E402
from snapshot_reader import evaluation_output  # noqa: E402
from serving.clickhouse_client import ClickHouseClient  # noqa: E402
from serving.ddl import tenant_db  # noqa: E402
from serving.evaluation import generate_questions, run_evaluation  # noqa: E402
from transform.silver.config import SilverConfig  # noqa: E402
from transform.silver.schema_registry import SilverMetadataRepository  # noqa: E402


def evaluate(tenant_id: str):
    catalog = get_latest_catalog(tenant_id)
    if not catalog:
        raise SystemExit(f"No catalog for '{tenant_id}'. Run scripts/build_catalog.py first.")

    config = SilverConfig.from_env()
    val_cfg = config.to_validation_config()
    silver_repo = SilverMetadataRepository(manifest_repo=ManifestRepository(config=val_cfg), config=config)
    s3 = S3Storage(config=val_cfg)
    ch = ClickHouseClient.admin_from_env(database=tenant_db(tenant_id))

    with tempfile.TemporaryDirectory(prefix="atlas_eval_") as tmp, duckdb.connect() as con:
        for dataset in catalog["datasets"]:
            out, problem = evaluation_output(silver_repo, tenant_id, dataset)
            if problem:
                raise SystemExit(f"{tenant_id}/{dataset}: {problem}")
            if not out:
                continue
            keys = sorted(k for k in s3.list_objects([out["silver_s3_prefix"]]) if k.endswith(".parquet"))
            files = [str(s3.download_to_temp(k, Path(tmp))) for k in keys]
            listed = ", ".join("'" + f.replace("'", "''") + "'" for f in files)
            con.execute(f'CREATE VIEW "{dataset}" AS SELECT * FROM read_parquet([{listed}], union_by_name = true)')

        served = lambda sql: ch.query(sql)[1]  # noqa: E731
        expected = lambda sql: con.execute(sql).fetchall()  # noqa: E731
        return run_evaluation(tenant_id, generate_questions(catalog), served, expected)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Evaluate served data against Silver.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--tenant")
    group.add_argument("--all-tenants", action="store_true")
    parser.add_argument("--min-accuracy", type=float, default=0.0)
    parser.add_argument("--print-failures", action="store_true")
    args = parser.parse_args()

    worst = 1.0
    for tenant in (list_tenants() if args.all_tenants else [args.tenant]):
        report = evaluate(tenant)
        worst = min(worst, report.accuracy)
        print(f"{tenant}: accuracy {report.accuracy:.1%} ({report.passed}/{report.total})")
        if args.print_failures:
            for r in report.results:
                if not r["passed"]:
                    print("  FAIL", json.dumps(r, ensure_ascii=False))
    raise SystemExit(0 if worst >= args.min_accuracy else 1)
