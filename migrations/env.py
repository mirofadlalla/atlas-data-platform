"""Alembic environment for the PostgreSQL metadata database.

The connection comes from the same POSTGRES_* variables as ``scripts/init_metadata.py``.
It works with both SQLAlchemy generations the project meets: 2.x with psycopg 3 (this project's
own driver) and 1.4 with psycopg2 (what the Airflow image pins, and which has no psycopg 3 dialect).
"""

import os

import sqlalchemy
from alembic import context
from sqlalchemy import create_engine, pool, text
from sqlalchemy.engine import URL

config = context.config
target_metadata = None   # migrations are written by hand; there is no ORM model to autogenerate from

# Serialises concurrent `upgrade` calls (several Airflow tasks call ensure_manifest_table at once).
MIGRATION_LOCK_KEY = 7_266_001


def driver_name() -> str:
    major = int(sqlalchemy.__version__.split(".")[0])
    return "postgresql+psycopg" if major >= 2 else "postgresql+psycopg2"


def database_url() -> URL:
    return URL.create(
        driver_name(),
        username=os.getenv("POSTGRES_USER", "atlas"),
        password=os.environ["POSTGRES_PASSWORD"] or None,
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DB", "atlas_metadata"),
    )


def run_migrations_online() -> None:
    engine = create_engine(database_url(), poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            # Taken before Alembic reads the current revision, released at commit.
            connection.execute(text(f"SELECT pg_advisory_xact_lock({MIGRATION_LOCK_KEY})"))
            context.run_migrations()


if context.is_offline_mode():
    raise RuntimeError("Offline (--sql) migrations are not supported: the baseline is conditional SQL.")
run_migrations_online()
