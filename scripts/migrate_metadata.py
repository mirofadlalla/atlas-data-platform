"""Run the metadata database migrations (Alembic).

    python scripts/migrate_metadata.py              # upgrade to the latest revision
    python scripts/migrate_metadata.py --current    # show the database's revision
    python scripts/migrate_metadata.py --revision 0001

Safe to run on a new database and on one created by the old ``init_metadata.py`` DDL, and safe to
run from several processes at once.
"""

import argparse
from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = PROJECT_ROOT / "migrations"


def alembic_config():
    from alembic.config import Config

    config = Config()
    config.set_main_option("script_location", str(MIGRATIONS_DIR))
    return config


def upgrade(revision: str = "head") -> None:
    from alembic import command

    command.upgrade(alembic_config(), revision)


def current() -> None:
    from alembic import command

    command.current(alembic_config(), verbose=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Migrate the Atlas metadata database.")
    parser.add_argument("--revision", default="head")
    parser.add_argument("--current", action="store_true", help="print the current revision and exit")
    args = parser.parse_args()
    if args.current:
        current()
    else:
        upgrade(args.revision)
        print(f"Metadata schema is at '{args.revision}'.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
