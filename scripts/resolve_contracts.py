"""Resolve, review and approve dataset contracts for a tenant.

    python scripts/resolve_contracts.py --tenant tenant_001                 # build/refresh contracts from the latest inference
    python scripts/resolve_contracts.py --tenant tenant_001 --review        # show proposed contracts for a person to check
    python scripts/resolve_contracts.py --tenant tenant_001 --approve orders --by omar
    python scripts/resolve_contracts.py --tenant tenant_001 --overrides edits.json --by omar
    python scripts/resolve_contracts.py --tenant tenant_001 --promote orders:RANGE:total_amount --by omar

``edits.json`` is ``{"<dataset>": {"<column>": {"role": "...", "target_type": "...", "date_order": "day_first", ...}}}``.

Needs the inference from scripts/classify_bronze.py. Nothing here touches Bronze or Silver data.
"""

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Dict, Optional

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.contracts.builder import apply_overrides, build_contract, promote_rule  # noqa: E402
from ingestion.contracts.policy import decide, reconcile, unresolved_inputs  # noqa: E402
from snapshot_reader import current_profile  # noqa: E402
from init_metadata import (  # noqa: E402
    approve_contract,
    get_approved_contract,
    get_latest_contract,
    get_latest_inference,
    insert_contract,
    list_contracts_by_status,
)


def _dump(value) -> str:
    return json.dumps(value, ensure_ascii=False, default=str)


def resolve(tenant_id: str) -> Dict[str, str]:
    """Build a candidate contract per dataset and store it as approved, proposed, or nothing (no change)."""
    inference = get_latest_inference(tenant_id)
    if not inference:
        raise SystemExit(f"No inference for '{tenant_id}'. Run scripts/classify_bronze.py first.")

    outcomes: Dict[str, str] = {}
    for dataset, classification in inference["datasets"].items():
        profile = current_profile(tenant_id, dataset)
        if profile is None:
            outcomes[dataset] = "skipped: no profile stored"
            continue

        rels = [r for r in inference["relationships"] if r["child_dataset"] == dataset]
        candidate = build_contract(tenant_id, dataset, profile, classification, rels)

        approved = get_approved_contract(tenant_id, dataset)
        latest = get_latest_contract(tenant_id, dataset)
        if approved:
            candidate = reconcile(approved["contract"], candidate)
        decision = decide(approved["contract"] if approved else None, candidate)

        if approved and decision.unchanged and candidate["contract_hash"] == approved["contract_hash"]:
            outcomes[dataset] = f"unchanged (v{approved['version']} approved)"
            continue
        if latest and latest["status"] == "proposed" and latest["contract_hash"] == candidate["contract_hash"]:
            outcomes[dataset] = f"unchanged (v{latest['version']} still waiting for review)"
            continue

        version = insert_contract(
            tenant_id, dataset, decision.status,
            _dump(candidate), candidate["contract_hash"],
            _dump([c.to_dict() for c in decision.changes]), _dump(decision.held),
        )
        outcomes[dataset] = f"v{version} {decision.status}: {decision.reason}"
    return outcomes


def review_sheet(tenant_id: str, only: Optional[str] = None) -> str:
    """Plain-text sheet for a person: each column's role, type and the evidence behind it."""
    proposed = list_contracts_by_status(tenant_id, "proposed")
    lines = []
    for dataset, row in sorted(proposed.items()):
        if only and dataset != only:
            continue
        c = row["contract"]
        ds = c["dataset"]
        lines.append(f"\n=== {dataset}  v{row['version']}  ({ds['table_kind']}, {ds['row_count_at_inference']} rows)")
        lines.append(f"primary key: {ds['primary_key'] or 'NONE'}  ({'; '.join(ds.get('primary_key_evidence', []))})")
        if row["held_reasons"]:
            lines.append("held because: " + "; ".join(row["held_reasons"]))
        for col in c["columns"]:
            flag = " [REVIEW]" if col.get("needs_review") else ""
            flag += " [NEEDS INPUT: " + col["needs_input"] + "]" if col.get("needs_input") else ""
            lines.append(f"  {col['name']:<28} {col['target_type']:<14} {col['role']:<14} conf {col['confidence']:.2f}{flag}")
            lines.append(f"      why: {'; '.join(col['evidence'])}")
        for rel in c["relationships"]:
            lines.append(f"  join: {rel['child_column']} -> {rel['parent_dataset']}.{rel['parent_column']} "
                         f"({rel['containment']:.1%} match, {rel['cardinality']})")
    return "\n".join(lines) if lines else "Nothing waiting for review."


def approve(tenant_id: str, target: str, by: str) -> str:
    dataset, _, version_text = target.partition(":")
    row = get_latest_contract(tenant_id, dataset)
    if not row:
        raise SystemExit(f"No contract for {dataset}")
    version = int(version_text) if version_text else row["version"]
    if row["version"] == version:
        pending = unresolved_inputs(row["contract"])
        if pending:
            raise SystemExit("Cannot approve yet; settle these first (use --overrides): " + "; ".join(pending))
    if approve_contract(tenant_id, dataset, version, by):
        return f"{dataset} v{version} approved by {by}"
    raise SystemExit(f"{dataset} v{version} is not in 'proposed' status; nothing approved")


def apply_edit_file(tenant_id: str, path: str, by: str) -> Dict[str, str]:
    edits: Dict[str, Dict[str, Any]] = json.loads(Path(path).read_text(encoding="utf-8"))
    outcomes = {}
    for dataset, column_edits in edits.items():
        row = get_latest_contract(tenant_id, dataset)
        if not row:
            raise SystemExit(f"No contract for {dataset}")
        new = apply_overrides(row["contract"], column_edits, by)
        version = insert_contract(tenant_id, dataset, "proposed", _dump(new), new["contract_hash"],
                                  _dump([{"kind": "manual_edit", "detail": f"{len(column_edits)} column(s) edited by {by}"}]),
                                  _dump([]), created_by=by)
        outcomes[dataset] = f"v{version} proposed with {len(column_edits)} edit(s); approve it to activate"
    return outcomes


def promote(tenant_id: str, target: str, by: str) -> str:
    dataset, _, rule_id = target.partition(":")
    row = get_approved_contract(tenant_id, dataset)
    if not row:
        raise SystemExit(f"{dataset} has no approved contract to change")
    new = promote_rule(row["contract"], rule_id)
    version = insert_contract(tenant_id, dataset, "proposed", _dump(new), new["contract_hash"],
                              _dump([{"kind": "rule_promoted", "detail": f"{rule_id} observe -> enforce"}]),
                              _dump([f"rule_promoted: {rule_id} needs approval"]), created_by=by)
    return f"{dataset} v{version} proposed: {rule_id} observe -> enforce; approve it to activate"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Resolve, review and approve dataset contracts.")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--tenant")
    group.add_argument("--all-tenants", action="store_true", help="Refresh contracts for every tenant (no approvals).")
    parser.add_argument("--approve-all", action="store_true",
                        help="Approve every proposed contract of --tenant. For demos and synthetic tenants only; "
                             "real tenants should be reviewed.")
    parser.add_argument("--review", nargs="?", const="*", help="Show proposed contracts (optionally one dataset).")
    parser.add_argument("--approve", help="dataset or dataset:version to approve")
    parser.add_argument("--overrides", help="JSON file of column edits")
    parser.add_argument("--promote", help="dataset:rule_id to move from observe to enforce")
    parser.add_argument("--by", default=None, help="Your name (required for approve, overrides, promote)")
    args = parser.parse_args()

    if args.all_tenants:
        from init_metadata import list_tenants  # noqa: E402

        for tenant in list_tenants():
            for ds, msg in resolve(tenant).items():
                print(f"{tenant}/{ds}: {msg}")
        raise SystemExit(0)

    if (args.approve or args.overrides or args.promote or args.approve_all) and not args.by:
        raise SystemExit("--by <your name> is required so approvals are attributable")

    if args.review is not None:
        print(review_sheet(args.tenant, None if args.review == "*" else args.review))
    elif args.approve_all:
        for ds in sorted(list_contracts_by_status(args.tenant, "proposed")):
            try:
                print(approve(args.tenant, ds, args.by))
            except SystemExit as exc:
                print(f"{ds}: not approved ({exc})")
    elif args.approve:
        print(approve(args.tenant, args.approve, args.by))
    elif args.overrides:
        for ds, msg in apply_edit_file(args.tenant, args.overrides, args.by).items():
            print(f"{ds}: {msg}")
    elif args.promote:
        print(promote(args.tenant, args.promote, args.by))
    else:
        for ds, msg in resolve(args.tenant).items():
            print(f"{ds}: {msg}")
