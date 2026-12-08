"""Try the agent tools by hand: catalog slice for a question, and optionally run SQL as the tenant's user.

    python scripts/ask_catalog.py --tenant tenant_001 "total revenue by status"
    python scripts/ask_catalog.py --tenant tenant_001 --sql "SELECT status, count() FROM orders GROUP BY status"

--sql runs through the same guard and the tenant's own read-only ClickHouse user the agent uses,
and records an audit row.
"""

import argparse
import json
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from init_metadata import get_latest_catalog, record_agent_audit  # noqa: E402
from serving.agent_tools import AtlasTools, TenantContext  # noqa: E402
from serving.clickhouse_client import ClickHouseClient  # noqa: E402

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Exercise the Atlas agent tools.")
    parser.add_argument("question", nargs="?", default="")
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--sql")
    args = parser.parse_args()

    catalog = get_latest_catalog(args.tenant)
    if not catalog:
        raise SystemExit(f"No catalog for '{args.tenant}'. Run scripts/build_catalog.py first.")
    executor = ClickHouseClient.for_agent(args.tenant) if args.sql else None
    tools = AtlasTools(TenantContext(tenant_id=args.tenant, role="cli"), catalog, executor, audit=record_agent_audit)
    if args.question:
        print(json.dumps(tools.get_catalog_slice(args.question), ensure_ascii=False, indent=2, default=str))
    if args.sql:
        print(json.dumps(tools.run_sql(args.sql, question=args.question or None), ensure_ascii=False, indent=2, default=str))
