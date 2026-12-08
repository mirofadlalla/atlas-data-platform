"""Thin ClickHouse HTTP client used by the loader (admin user) and the agent tools (tenant user)."""

from __future__ import annotations

import os
from typing import Any, Dict, List, Optional, Sequence, Tuple

from serving.ddl import agent_password, agent_user, tenant_db


class ClickHouseClient:
    def __init__(self, host: str, port: int, username: str, password: str, database: Optional[str] = None, secure: bool = False):
        import clickhouse_connect  # imported lazily so unit tests need no server or driver

        kwargs: Dict[str, Any] = dict(host=host, port=port, username=username, password=password, secure=secure)
        if database:
            kwargs["database"] = database
        self._client = clickhouse_connect.get_client(**kwargs)

    @classmethod
    def admin_from_env(cls, database: Optional[str] = None) -> "ClickHouseClient":
        return cls(
            host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
            port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
            username=os.getenv("CLICKHOUSE_USER", "atlas"),
            password=os.environ["CLICKHOUSE_PASSWORD"],
            database=database,
        )

    @classmethod
    def for_agent(cls, tenant_id: str, secret: Optional[str] = None) -> "ClickHouseClient":
        """Client authenticated as the tenant's own read-only user: the database is the tenant boundary."""
        return cls(
            host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
            port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
            username=agent_user(tenant_id),
            password=agent_password(tenant_id, secret or os.environ["ATLAS_AGENT_SECRET"]),
            database=tenant_db(tenant_id),
        )

    def command(self, sql: str, settings: Optional[Dict[str, Any]] = None) -> Any:
        return self._client.command(sql, settings=settings or {})

    def query(self, sql: str, settings: Optional[Dict[str, Any]] = None) -> Tuple[List[str], List[Sequence[Any]]]:
        result = self._client.query(sql, settings=settings or {})
        return list(result.column_names), [tuple(r) for r in result.result_rows]

    def exists_table(self, db: str, table: str) -> bool:
        return bool(int(self._client.command(f"EXISTS TABLE `{db}`.`{table}`")))

    def insert_arrow(self, db: str, table: str, arrow_table: Any) -> None:
        self._client.insert_arrow(table, arrow_table, database=db)
