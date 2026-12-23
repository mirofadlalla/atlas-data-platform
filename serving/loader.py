"""Load a tenant's Silver datasets into ClickHouse from approved contracts (plan change 6).

Per tenant: create its database, then for every dataset that has an *approved* contract and
a successful Silver output: rebuild the table in a staging name, insert the Silver rows,
and swap it in with ``EXCHANGE TABLES`` so a reader never sees a half-loaded table. Silver
publishes full snapshots, so a rebuild is always correct, and it also absorbs new columns,
widened types and incompatible changes without in-place ALTERs. A load is skipped when the
Silver output and the contract are unchanged. After the tables, the generic Gold is rebuilt
(daily rollups, join views) and the tenant's agent user is re-granted.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
import tempfile
from typing import Any, Callable, Dict, List, Optional

from serving import ddl

LOADER_VERSION = 1


@dataclass
class DatasetLoad:
    dataset: str
    status: str  # LOADED | SKIPPED | HELD | FAILED
    rows: int = 0
    detail: str = ""
    snapshot_id: Optional[str] = None   # the snapshot the served data was built from
    stale: bool = False                 # True when that is not the dataset's current snapshot


@dataclass
class LoadReport:
    tenant_id: str
    database: str
    datasets: List[DatasetLoad] = field(default_factory=list)
    rollups: List[str] = field(default_factory=list)
    views: List[str] = field(default_factory=list)

    @property
    def failed(self) -> bool:
        return any(d.status == "FAILED" for d in self.datasets)


def to_arrow(table, contract: Dict[str, Any]):
    """Project a Silver Arrow table to the contract's served columns with ClickHouse-friendly types."""
    import pyarrow as pa

    arrays, names = [], []
    for col in ddl.serving_columns(contract):
        name, target = col["name"], col["target_type"].upper()
        pa_type = _arrow_type(target)
        if name in table.column_names:
            arr = table.column(name)
            if arr.type != pa_type:
                arr = arr.cast(pa_type, safe=False)
        else:
            arr = pa.nulls(table.num_rows, type=pa_type)
        arrays.append(arr)
        names.append(name)
    return pa.Table.from_arrays(arrays, names=names)


def _arrow_type(target: str):
    import pyarrow as pa

    if target.startswith("DECIMAL"):
        inner = target[target.index("(") + 1: target.index(")")].split(",")
        return pa.decimal128(int(inner[0]), int(inner[1]))
    return {
        "BIGINT": pa.int64(), "INTEGER": pa.int32(), "SMALLINT": pa.int16(), "TINYINT": pa.int8(),
        "DOUBLE": pa.float64(), "FLOAT": pa.float32(), "BOOLEAN": pa.bool_(),
        "DATE": pa.date32(), "TIMESTAMP": pa.timestamp("ms"), "STRING": pa.string(),
    }.get(target, pa.string())


class ServingLoader:
    """Orchestrates a tenant load. Collaborators are injected so the logic is testable without servers.

    ``ch``                     ClickHouse client (command / exists_table / insert_arrow)
    ``contract_provider``      (tenant, dataset) -> approved contract dict | None
    ``output_provider``        (tenant, dataset) -> latest successful Silver output dict | None
    ``silver_reader``          (silver_s3_prefix) -> pyarrow.Table
    ``load_log``               object with get_last(tenant, dataset) and record(...)
    """

    def __init__(
        self,
        ch,
        contract_provider: Callable[[str, str], Optional[Dict[str, Any]]],
        output_provider: Callable[[str, str], Optional[Dict[str, Any]]],
        silver_reader: Callable[[str], Any],
        load_log,
        agent_secret: str,
        definer: str = "atlas",
        include_pii_user: bool = False,
        max_rollups: int = 40,
    ):
        self.ch, self.contract_provider, self.output_provider = ch, contract_provider, output_provider
        self.silver_reader, self.load_log = silver_reader, load_log
        self.agent_secret, self.definer = agent_secret, definer
        self.include_pii_user, self.max_rollups = include_pii_user, max_rollups

    def load_tenant(self, tenant_id: str, datasets: List[str], force: bool = False) -> LoadReport:
        db = ddl.tenant_db(tenant_id)
        report = LoadReport(tenant_id=tenant_id, database=db)
        self.ch.command(f"CREATE DATABASE IF NOT EXISTS {ddl.q(db)}")

        served: Dict[str, Dict[str, Any]] = {}
        for dataset in sorted(datasets):
            contract = self.contract_provider(tenant_id, dataset)
            if contract is None:
                report.datasets.append(DatasetLoad(dataset, "HELD", detail="no approved contract yet"))
                continue
            output = self.output_provider(tenant_id, dataset)
            if output is None:
                report.datasets.append(DatasetLoad(dataset, "HELD", detail="no successful Silver output"))
                continue
            try:
                result = self._load_dataset(tenant_id, db, dataset, contract, output, force)
                report.datasets.append(result)
                if result.status in {"LOADED", "SKIPPED"}:
                    served[dataset] = contract
            except Exception as exc:  # noqa: BLE001  one dataset failing must not stop the others
                report.datasets.append(DatasetLoad(dataset, "FAILED", detail=str(exc)[:500]))

        if served:
            self._build_gold_and_access(tenant_id, db, served, report)
        return report

    # ------------------------------------------------------------------

    def _load_dataset(self, tenant_id, db, dataset, contract, output, force) -> DatasetLoad:
        # Silver always writes the same manifest key (``<prefix>_manifest.json``), so that key alone cannot tell
        # a republished dataset from an unchanged one. The Silver run that published the files can.
        manifest = output.get("manifest_s3_key") or output.get("silver_s3_prefix")
        source_key = f"{manifest}@{output['silver_run_id']}" if output.get("silver_run_id") else manifest
        snapshot_id, stale = output.get("snapshot_id"), bool(output.get("stale"))
        note = self._stale_note(output) if stale else ""
        last = self.load_log.get_last(tenant_id, dataset)
        if (
            not force and last
            and last["silver_source"] == source_key
            and last["contract_hash"] == contract["contract_hash"]
            and last["loader_version"] == LOADER_VERSION
            and self.ch.exists_table(db, dataset)
        ):
            return DatasetLoad(dataset, "SKIPPED", rows=last["row_count"],
                               detail=("Silver output and contract unchanged" + note),
                               snapshot_id=snapshot_id, stale=stale)

        arrow = to_arrow(self.silver_reader(output["silver_s3_prefix"]), contract)
        staging = ddl.staging_name(dataset)

        self.ch.command(f"DROP TABLE IF EXISTS {ddl.fq(db, staging)}")
        self.ch.command(ddl.table_sql(db, staging, contract))
        if arrow.num_rows:
            self.ch.insert_arrow(db, staging, arrow)
        if self.ch.exists_table(db, dataset):
            self.ch.command(f"EXCHANGE TABLES {ddl.fq(db, staging)} AND {ddl.fq(db, dataset)}")
            self.ch.command(f"DROP TABLE {ddl.fq(db, staging)}")
        else:
            self.ch.command(f"RENAME TABLE {ddl.fq(db, staging)} TO {ddl.fq(db, dataset)}")

        self.load_log.record(
            tenant_id=tenant_id, dataset=dataset, silver_source=source_key,
            contract_hash=contract["contract_hash"], loader_version=LOADER_VERSION,
            row_count=arrow.num_rows, snapshot_id=snapshot_id,
        )
        return DatasetLoad(dataset, "LOADED", rows=arrow.num_rows, detail=note.strip(), snapshot_id=snapshot_id, stale=stale)

    @staticmethod
    def _stale_note(output) -> str:
        return (
            f" [STALE: serving snapshot {output.get('snapshot_id') or 'unlinked'}, but the dataset is at "
            f"{output.get('current_snapshot_id')}; Silver has not processed it yet]"
        )

    def _build_gold_and_access(self, tenant_id, db, served, report: LoadReport) -> None:
        rollups = ddl.rollup_specs(served, max_objects=self.max_rollups)
        for spec in rollups:
            self.ch.command(ddl.rollup_sql(db, spec))
            report.rollups.append(spec["table"])
        views = ddl.join_view_specs(served)
        for spec in views:
            self.ch.command(ddl.join_view_sql(db, spec, served, self.definer))
            report.views.append(spec["view"])
        password = ddl.agent_password(tenant_id, self.agent_secret)
        for stmt in ddl.access_statements(tenant_id, password, served, rollups, views, self.include_pii_user):
            self.ch.command(stmt)


# --------------------------------------------------------------------------
# default Silver reader (S3 -> Arrow)
# --------------------------------------------------------------------------

def make_silver_reader(s3_storage) -> Callable[[str], Any]:
    import pyarrow as pa
    import pyarrow.parquet as pq

    def read(prefix: str):
        objs = s3_storage.list_objects([prefix])
        keys = sorted(k for k in objs if k.endswith(".parquet"))
        if not keys:
            raise FileNotFoundError(f"No Silver Parquet files under {prefix}")
        with tempfile.TemporaryDirectory(prefix="atlas_serve_") as tmp:
            tables = [pq.read_table(str(s3_storage.download_to_temp(k, Path(tmp)))) for k in keys]
            return pa.concat_tables(tables, promote_options="default")

    return read
