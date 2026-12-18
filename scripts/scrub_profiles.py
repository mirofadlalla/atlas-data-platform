"""Apply the default-deny privacy policy to profiles stored before it existed.

    python scripts/scrub_profiles.py --dry-run     # show what would change
    python scripts/scrub_profiles.py               # rewrite the stored profiles

Removes ``samples`` and every ``top_values`` list that fails the policy (personal/contact column
names, sensitive value patterns, multi-word values, high cardinality...). Safe categorical values
(statuses, currency codes, flags) are kept. It is idempotent. Approved contracts are never
modified; ``--report-contracts`` only lists learned value sets that the policy would not keep, so
a person can decide whether to re-approve them.
"""

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Dict, Iterable, List, Tuple

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from ingestion.profiling.privacy import check_values, name_pii_hint, scrub_legacy_profile  # noqa: E402


def scrub_rows(rows: Iterable[Tuple[int, Dict[str, Any]]]) -> List[Tuple[int, Dict[str, Any]]]:
    """``[(id, profile)]`` in, ``[(id, scrubbed_profile)]`` out for the profiles that needed changes."""
    updates = []
    for row_id, profile in rows:
        scrubbed, changed = scrub_legacy_profile(profile)
        if changed:
            updates.append((row_id, scrubbed))
    return updates


def risky_value_sets(contract: Dict[str, Any]) -> List[Tuple[str, str]]:
    """``[(column, reason)]`` for learned ``allowed_values`` rules the policy would not retain."""
    findings = []
    for rule in contract.get("rules", []):
        if rule.get("type") != "allowed_values" or not rule.get("column"):
            continue
        column = rule["column"]
        reason = "pii_name_hint" if name_pii_hint(column) else check_values((rule.get("params") or {}).get("values", []))
        if reason:
            findings.append((column, reason))
    return findings


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="report changes without writing")
    parser.add_argument("--report-contracts", action="store_true", help="list approved contracts with risky value sets")
    args = parser.parse_args()

    from init_metadata import get_connection  # imported late so the pure helpers need no database

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, tenant_id, dataset, profile_json FROM dataset_profiles ORDER BY id")
            fetched = cur.fetchall()
            meta = {r[0]: (r[1], r[2]) for r in fetched}
            updates = scrub_rows((r[0], r[3]) for r in fetched)

            for row_id, scrubbed in updates:
                tenant, dataset = meta[row_id]
                print(f"{'WOULD SCRUB' if args.dry_run else 'SCRUB'} | {tenant} | {dataset} | profile id={row_id}")
                if not args.dry_run:
                    cur.execute(
                        "UPDATE dataset_profiles SET profile_json = %s::jsonb WHERE id = %s",
                        (json.dumps(scrubbed, ensure_ascii=False), row_id),
                    )
            print(f"{len(updates)} of {len(fetched)} profile(s) {'need' if args.dry_run else 'had'} scrubbing")

            if args.report_contracts:
                cur.execute(
                    "SELECT tenant_id, dataset, version, contract_json FROM dataset_contracts WHERE status = 'approved'"
                )
                for tenant, dataset, version, contract in cur.fetchall():
                    for column, reason in risky_value_sets(contract):
                        print(f"REVIEW | {tenant} | {dataset} v{version} | {column}: {reason}")
        if args.dry_run:
            conn.rollback()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
