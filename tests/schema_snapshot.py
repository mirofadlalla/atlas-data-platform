"""Describe a PostgreSQL schema as plain data so two schemas can be compared exactly."""

from typing import Any, Dict

IGNORED_TABLES = {"alembic_version"}


def snapshot(conn) -> Dict[str, Any]:
    """Columns, constraints and indexes of every table in ``public`` (ignoring Alembic's bookkeeping)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name, column_name, ordinal_position, data_type, character_maximum_length,
                   numeric_precision, numeric_scale, is_nullable, column_default, is_identity, identity_generation
            FROM information_schema.columns WHERE table_schema = 'public'
            ORDER BY table_name, ordinal_position
            """
        )
        columns: Dict[str, Any] = {}
        for t, c, pos, dtype, clen, nprec, nscale, nullable, default, ident, gen in cur.fetchall():
            if t in IGNORED_TABLES:
                continue
            columns.setdefault(t, []).append(
                {"name": c, "type": dtype, "len": clen, "precision": nprec, "scale": nscale,
                 "nullable": nullable, "default": default, "identity": ident, "generation": gen}
            )

        cur.execute(
            """
            SELECT c.relname, con.conname, con.contype, pg_get_constraintdef(con.oid)
            FROM pg_constraint con
            JOIN pg_class c ON c.oid = con.conrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public' ORDER BY c.relname, con.conname
            """
        )
        constraints: Dict[str, Any] = {}
        for t, name, ctype, definition in cur.fetchall():
            if t not in IGNORED_TABLES:
                constraints.setdefault(t, []).append({"name": name, "kind": ctype, "definition": definition})

        cur.execute("SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY tablename, indexname")
        indexes: Dict[str, Any] = {}
        for t, name, definition in cur.fetchall():
            if t not in IGNORED_TABLES:
                indexes.setdefault(t, []).append({"name": name, "definition": definition})

    return {"columns": columns, "constraints": constraints, "indexes": indexes}
