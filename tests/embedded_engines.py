"""Optional real engines for tests: embedded ClickHouse (chdb) and a bundled PostgreSQL (pgserver).

``pip install chdb pgserver`` to enable tests/test_embedded_*.py; they skip when the packages are missing.
"""

import importlib.util
from pathlib import Path
import tempfile

import pyarrow.parquet as pq

HAS_CHDB = importlib.util.find_spec("chdb") is not None
HAS_PGSERVER = importlib.util.find_spec("pgserver") is not None

_SHARED = {}


class ChdbClient:
    """Embedded ClickHouse behind the interface of serving.clickhouse_client.ClickHouseClient.

    The embedded server is a per-process singleton, so use ``ChdbClient.shared()``.
    It has no access management, so user/grant statements are syntax-checked with ClickHouse's own
    parser (EXPLAIN AST) instead of executed; everything else runs for real.
    """

    PARSE_ONLY = ("CREATE USER", "ALTER USER", "REVOKE", "GRANT", "CREATE QUOTA")

    @classmethod
    def shared(cls):
        if "ch" not in _SHARED:
            _SHARED["ch"] = cls()
        return _SHARED["ch"]

    def __init__(self):
        from chdb import session

        self.dir = tempfile.mkdtemp(prefix="chdb_")
        self.s = session.Session(self.dir)
        self.log, self.parsed_only = [], []

    def command(self, sql, settings=None):
        self.log.append(sql)
        if sql.startswith(self.PARSE_ONLY):
            self.s.query("EXPLAIN AST " + sql)
            self.parsed_only.append(sql)
            return
        self.s.query(sql)

    def query(self, sql, settings=None):
        table = self.s.query(sql, "ArrowTable")
        return list(table.column_names), [tuple(r.values()) for r in table.to_pylist()]

    def exists_table(self, db, table):
        rows = self.s.query(f"EXISTS TABLE `{db}`.`{table}`", "ArrowTable").to_pylist()
        return bool(list(rows[0].values())[0])

    def insert_arrow(self, db, table, arrow_table):
        path = Path(self.dir) / f"ins_{db}_{table}.parquet"
        pq.write_table(arrow_table, path)
        self.s.query(f"INSERT INTO `{db}`.`{table}` SELECT * FROM file('{path}', Parquet)")
