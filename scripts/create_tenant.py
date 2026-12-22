"""Create, rename or suspend a tenant. Tenants are provisioned by an operator, never by the upload API.

    python scripts/create_tenant.py acme --name "Acme Corp"      # prints the tenant UUID
    python scripts/create_tenant.py acme --status suspended

The printed UUID is what the identity provider must put in the token's tenant claim
(``tenant_id`` by default). ``acme`` is the tenant's external id: the name of its folder in the landing zone.
"""

import argparse
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for p in (PROJECT_ROOT, PROJECT_ROOT / "scripts"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from init_metadata import ensure_manifest_table, get_connection  # noqa: E402
from upload_sessions import TENANT_DIR_RE  # noqa: E402


def upsert_tenant(external_id: str, display_name=None, status=None) -> str:
    if not TENANT_DIR_RE.match(external_id):
        raise ValueError("external id must be 1-63 characters: letters, digits, '_', '-' or '.', starting with a letter or digit")
    with get_connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO tenants (external_id, display_name, status) VALUES (%s, %s, COALESCE(%s, 'active'))
            ON CONFLICT (external_id) DO UPDATE SET
                display_name = COALESCE(EXCLUDED.display_name, tenants.display_name),
                status = COALESCE(%s, tenants.status)
            RETURNING id
            """,
            (external_id, display_name, status, status),
        )
        return str(cur.fetchone()[0])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("external_id")
    parser.add_argument("--name")
    parser.add_argument("--status", choices=["active", "suspended"])
    args = parser.parse_args()
    ensure_manifest_table()
    print(upsert_tenant(args.external_id, args.name, args.status))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
