"""Landing-zone file handling for Bronze ingestion.

Responsibilities (plan change 1, "ingest real data"):

* discover files under a landing zone, tenant identity taken from the
  ``tenant_id=<id>`` (or plain ``<id>``) folder;
* gate every file before it is read (type, size, emptiness, archive and
  column limits) and say why a file was refused;
* sniff encoding, delimiter and quoting for text files;
* convert to Bronze Parquet *without reinterpreting values*: text formats
  (CSV/TSV, Excel, JSON) land with every column as text, typed sources
  (Parquet) keep their native types;
* clean column names to snake_case, never colliding with Bronze lineage
  columns, and return the source->clean mapping.

Typing is deliberately not done here; it belongs to Silver.
"""

from __future__ import annotations

import codecs
import csv
from dataclasses import dataclass, field
from datetime import date, datetime, time
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Dict, Iterator, List, Optional, Tuple
import unicodedata
import zipfile

import duckdb

LINEAGE_COLUMNS: Tuple[str, ...] = ("tenant_id", "dataset", "source_file", "ingested_at")

TEXT_EXTENSIONS = {".csv", ".tsv", ".txt"}
EXCEL_EXTENSIONS = {".xlsx", ".xlsm"}
JSON_EXTENSIONS = {".json", ".jsonl", ".ndjson"}
PARQUET_EXTENSIONS = {".parquet"}
SUPPORTED_EXTENSIONS = (
    TEXT_EXTENSIONS | EXCEL_EXTENSIONS | JSON_EXTENSIONS | PARQUET_EXTENSIONS
)

CANDIDATE_DELIMITERS = [",", ";", "\t", "|"]
SNIFF_BYTES = 256 * 1024


class FileRejected(Exception):
    """Raised when a landed file fails the file gate or cannot be read faithfully."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class GateLimits:
    max_file_bytes: int = 1024 * 1024 * 1024
    max_columns: int = 2000
    max_rows: int = 100_000_000
    max_uncompressed_bytes: int = 4 * 1024 * 1024 * 1024
    max_zip_ratio: int = 200

    @classmethod
    def from_env(cls) -> "GateLimits":
        defaults = cls()
        return cls(
            max_file_bytes=int(float(os.getenv("ATLAS_MAX_FILE_MB", defaults.max_file_bytes / 1048576)) * 1048576),
            max_columns=int(os.getenv("ATLAS_MAX_COLUMNS", defaults.max_columns)),
            max_rows=int(os.getenv("ATLAS_MAX_ROWS", defaults.max_rows)),
        )


@dataclass(frozen=True)
class LandedUnit:
    """One dataset to ingest: a file, or one sheet of a workbook."""

    tenant_id: str
    path: Path
    dataset: str
    sheet: Optional[str] = None

    @property
    def source_file(self) -> str:
        return self.path.name


@dataclass
class ConversionResult:
    """Outcome of converting a unit into a Bronze Parquet file."""

    parquet_path: Path
    row_count: int
    source_format: str
    column_mapping: Dict[str, str]  # clean name -> source name
    dialect: Dict[str, object] = field(default_factory=dict)


# --------------------------------------------------------------------------
# Names
# --------------------------------------------------------------------------

_CAMEL_1 = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_2 = re.compile(r"([a-z0-9])([A-Z])")
_NON_WORD = re.compile(r"[^\w]+", re.UNICODE)


def clean_identifier(raw: object) -> str:
    """snake_case an identifier, keeping Unicode letters (Arabic headers survive)."""
    text = unicodedata.normalize("NFKC", str(raw if raw is not None else ""))
    text = text.replace("\ufeff", "").strip()
    text = _CAMEL_2.sub(r"\1_\2", _CAMEL_1.sub(r"\1_\2", text))
    text = _NON_WORD.sub("_", text).strip("_").lower()
    text = re.sub(r"_+", "_", text)
    if text and text[0].isdigit():
        text = f"c_{text}"
    return text


def clean_column_names(raw_names: List[object]) -> List[Tuple[str, str]]:
    """Return ``[(source_name, clean_name)]`` with empties, duplicates and lineage clashes resolved.

    A source column called ``tenant_id`` (or any lineage name) becomes
    ``source_tenant_id`` so it can never be mistaken for the platform's tenant column.
    """
    used = set(LINEAGE_COLUMNS)
    result: List[Tuple[str, str]] = []
    for index, raw in enumerate(raw_names, start=1):
        base = clean_identifier(raw)
        if not base:
            base = f"column_{index}"
        if base in LINEAGE_COLUMNS:
            base = f"source_{base}"
        candidate, suffix = base, 2
        while candidate in used:
            candidate = f"{base}_{suffix}"
            suffix += 1
        used.add(candidate)
        result.append((str(raw), candidate))
    return result


def clean_dataset_name(stem: str) -> str:
    name = clean_identifier(stem)
    return name or "dataset"


# --------------------------------------------------------------------------
# Discovery
# --------------------------------------------------------------------------

def tenant_from_folder(folder_name: str) -> str:
    return folder_name.split("=", 1)[1] if folder_name.startswith("tenant_id=") else folder_name


def discover(landing_dir: Path, limits: Optional[GateLimits] = None) -> Iterator[LandedUnit]:
    """Yield units found under ``<landing>/<tenant folder>/**``.

    Dataset name is the cleaned file name. A workbook with several non-empty
    sheets yields one unit per sheet named ``<file>__<sheet>``.
    Hidden files, the ``rejected`` folder and unsupported files are ignored here;
    unsupported files that look like data are still surfaced so the gate can reject them.
    """
    for tenant_dir in sorted(p for p in landing_dir.iterdir() if p.is_dir()):
        if tenant_dir.name in {"rejected"} or tenant_dir.name.startswith("."):
            continue
        tenant_id = tenant_from_folder(tenant_dir.name)
        for path in sorted(p for p in tenant_dir.rglob("*") if p.is_file()):
            if path.name.startswith(".") or path.name.endswith(".reason.json"):
                continue
            if "rejected" in path.relative_to(tenant_dir).parts:
                continue
            dataset = clean_dataset_name(path.stem)
            if path.suffix.lower() in EXCEL_EXTENSIONS:
                try:
                    sheets = _non_empty_sheets(path)
                except Exception:
                    yield LandedUnit(tenant_id, path, dataset)  # gate will reject with a reason
                    continue
                if len(sheets) > 1:
                    for sheet in sheets:
                        yield LandedUnit(
                            tenant_id, path, f"{dataset}__{clean_identifier(sheet) or 'sheet'}", sheet
                        )
                    continue
                yield LandedUnit(tenant_id, path, dataset, sheets[0] if sheets else None)
            else:
                yield LandedUnit(tenant_id, path, dataset)


# --------------------------------------------------------------------------
# Gate
# --------------------------------------------------------------------------

def gate_check(path: Path, limits: Optional[GateLimits] = None) -> None:
    """Raise :class:`FileRejected` with a human-readable reason if the file must not be read."""
    limits = limits or GateLimits.from_env()
    suffix = path.suffix.lower()
    if suffix == ".zip" or suffix in {".gz", ".tar", ".7z", ".rar"}:
        raise FileRejected("archives are not supported yet; upload the extracted files")
    if suffix not in SUPPORTED_EXTENSIONS:
        raise FileRejected(f"unsupported file type '{suffix or '(none)'}'")
    size = path.stat().st_size
    if size == 0:
        raise FileRejected("file is empty")
    if size > limits.max_file_bytes:
        raise FileRejected(f"file is {size} bytes, over the {limits.max_file_bytes} byte limit")

    with path.open("rb") as handle:
        head = handle.read(8)
    if suffix in EXCEL_EXTENSIONS:
        if not head.startswith(b"PK"):
            raise FileRejected("file has an Excel extension but is not an .xlsx workbook")
        try:
            with zipfile.ZipFile(path) as archive:
                total = sum(info.file_size for info in archive.infolist())
        except zipfile.BadZipFile:
            raise FileRejected("workbook is corrupt (not a valid zip container)")
        if total > limits.max_uncompressed_bytes or total > size * limits.max_zip_ratio:
            raise FileRejected("workbook expands to an unsafe size (possible zip bomb)")
    elif suffix in PARQUET_EXTENSIONS:
        if head[:4] != b"PAR1":
            raise FileRejected("file has a .parquet extension but is not a Parquet file")
    elif head.startswith(b"PK") or head.startswith(b"\x7fELF") or head.startswith(b"MZ"):
        raise FileRejected("file content is binary, not text")


# --------------------------------------------------------------------------
# Text sniffing
# --------------------------------------------------------------------------

_BOMS = [
    (codecs.BOM_UTF32_LE, "utf-32"),
    (codecs.BOM_UTF32_BE, "utf-32"),
    (codecs.BOM_UTF8, "utf-8-sig"),
    (codecs.BOM_UTF16_LE, "utf-16"),
    (codecs.BOM_UTF16_BE, "utf-16"),
]
_ARABIC = re.compile(r"[\u0600-\u06FF]")


def detect_encoding(sample: bytes, whole_file_is_sample: bool = False) -> str:
    """Pick a text encoding: BOM, strict UTF-8, then Windows-1256 (Arabic), then Windows-1252."""
    for bom, name in _BOMS:
        if sample.startswith(bom):
            return name
    if b"\x00" in sample:
        raise FileRejected("file contains NUL bytes without a Unicode byte-order mark; not a text file")
    try:
        sample.decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError as exc:
        # a sample cut in the middle of a multi-byte character is still UTF-8
        if not whole_file_is_sample and exc.start >= len(sample) - 4:
            try:
                sample[: exc.start].decode("utf-8")
                return "utf-8"
            except UnicodeDecodeError:
                pass
    try:
        decoded = sample.decode("cp1256")
        letters = [ch for ch in decoded if ch.isalpha()]
        if letters and len(_ARABIC.findall(decoded)) / len(letters) > 0.3:
            return "cp1256"
    except UnicodeDecodeError:
        pass
    return "cp1252"


def _transcode_to_utf8(source: Path, encoding: str, target: Path) -> None:
    with source.open("r", encoding=encoding, errors="strict", newline="") as src, \
            target.open("w", encoding="utf-8", newline="") as dst:
        while True:
            chunk = src.read(1024 * 1024)
            if not chunk:
                break
            dst.write(chunk)


def sniff_dialect(text_sample: str, suffix: str) -> Dict[str, object]:
    """Detect delimiter and quote character from a decoded sample."""
    lines = [ln for ln in text_sample.splitlines() if ln.strip()][:50]
    if not lines:
        raise FileRejected("file has no readable lines")
    if suffix == ".tsv":
        delimiter = "\t"
    else:
        best, best_score = ",", -1.0
        for candidate in CANDIDATE_DELIMITERS:
            counts = [len(next(csv.reader([ln], delimiter=candidate))) for ln in lines]
            first = counts[0]
            if first < 2:
                continue
            consistency = sum(1 for c in counts if c == first) / len(counts)
            score = consistency * 10 + min(first, 50) / 50
            if score > best_score:
                best, best_score = candidate, score
        delimiter = best
    quote = '"'
    return {"delimiter": delimiter, "quote": quote, "header": True}


def _q(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _lit(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


# --------------------------------------------------------------------------
# Excel
# --------------------------------------------------------------------------

def _non_empty_sheets(path: Path) -> List[str]:
    from openpyxl import load_workbook

    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        names = []
        for sheet in workbook.worksheets:
            if sheet.sheet_state != "visible":
                continue
            for row in sheet.iter_rows(values_only=True):
                if any(cell not in (None, "") for cell in row):
                    names.append(sheet.title)
                    break
        return names
    finally:
        workbook.close()


def _excel_cell_text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.date().isoformat() if value.time() == time(0) else value.isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        return repr(value)
    return str(value)


def _excel_to_csv(path: Path, sheet: Optional[str], target: Path, limits: GateLimits) -> None:
    from openpyxl import load_workbook

    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        worksheet = workbook[sheet] if sheet else workbook.worksheets[0]
        with target.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            width = 0
            for row_number, row in enumerate(worksheet.iter_rows(values_only=True)):
                values = list(row)
                if row_number == 0:
                    while values and values[-1] in (None, ""):
                        values.pop()
                    width = len(values)
                    if width == 0:
                        raise FileRejected("sheet has no header row")
                    if width > limits.max_columns:
                        raise FileRejected(f"sheet has {width} columns, over the {limits.max_columns} limit")
                values = (values + [None] * width)[:width]
                writer.writerow([_excel_cell_text(v) for v in values])
    finally:
        workbook.close()


# --------------------------------------------------------------------------
# Conversion
# --------------------------------------------------------------------------

def _lineage_select(tenant_id: str, dataset: str, source_file: str, ingested_at: datetime) -> str:
    return (
        f"{_lit(tenant_id)} AS tenant_id, {_lit(dataset)} AS dataset, "
        f"{_lit(source_file)} AS source_file, "
        f"CAST({_lit(ingested_at.isoformat())} AS TIMESTAMPTZ) AS ingested_at"
    )


def _write_parquet(
    con: duckdb.DuckDBPyConnection,
    select_sql: str,
    output: Path,
    metadata: Dict[str, str],
) -> int:
    kv = ", ".join(f"{_lit(k)}: {_lit(v)}" for k, v in metadata.items())
    con.execute(
        f"COPY ({select_sql}) TO {_lit(str(output))} "
        f"(FORMAT PARQUET, COMPRESSION ZSTD, KV_METADATA {{{kv}}})"
    )
    return int(con.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(output)]).fetchone()[0])


def _metadata(unit: LandedUnit, source_format: str, mapping: Dict[str, str], dialect: Dict[str, object]) -> Dict[str, str]:
    return {
        "atlas.source_format": source_format,
        "atlas.source_file": unit.source_file,
        "atlas.column_mapping": json.dumps(mapping, ensure_ascii=False),
        "atlas.dialect": json.dumps(dialect, ensure_ascii=False),
    }


def convert_to_parquet(
    unit: LandedUnit,
    output: Path,
    ingested_at: datetime,
    limits: Optional[GateLimits] = None,
) -> ConversionResult:
    """Convert a gated unit to Bronze Parquet, raw-faithful. Raises FileRejected or the engine's error."""
    limits = limits or GateLimits.from_env()
    suffix = unit.path.suffix.lower()
    output.parent.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="atlas_land_") as tmp:
        tmp_dir = Path(tmp)
        with duckdb.connect() as con:
            if suffix in PARQUET_EXTENSIONS:
                result = _convert_parquet(con, unit, output, ingested_at, limits)
            elif suffix in JSON_EXTENSIONS:
                result = _convert_json(con, unit, output, ingested_at, limits)
            else:
                if suffix in EXCEL_EXTENSIONS:
                    csv_path = tmp_dir / "sheet.csv"
                    _excel_to_csv(unit.path, unit.sheet, csv_path, limits)
                    dialect: Dict[str, object] = {
                        "delimiter": ",", "quote": '"', "header": True,
                        "encoding": "utf-8", "sheet": unit.sheet or "",
                    }
                    result = _convert_text(con, unit, csv_path, dialect, output, ingested_at, limits, "xlsx")
                else:
                    result = _convert_text_file(con, unit, tmp_dir, output, ingested_at, limits)

    if result.row_count > limits.max_rows:
        output.unlink(missing_ok=True)
        raise FileRejected(f"file has {result.row_count} rows, over the {limits.max_rows} row limit")
    return result


def _convert_text_file(con, unit, tmp_dir, output, ingested_at, limits) -> ConversionResult:
    size = unit.path.stat().st_size
    with unit.path.open("rb") as handle:
        sample = handle.read(SNIFF_BYTES)
    encoding = detect_encoding(sample, whole_file_is_sample=size <= SNIFF_BYTES)

    readable = unit.path
    if encoding != "utf-8":
        readable = tmp_dir / "utf8.txt"
        try:
            _transcode_to_utf8(unit.path, encoding, readable)
        except UnicodeError as exc:
            raise FileRejected(f"file is not valid {encoding} text: {exc}")
    if encoding == "utf-8-sig":
        encoding_label = "utf-8-sig"
    else:
        encoding_label = encoding

    with readable.open("r", encoding="utf-8", newline="") as handle:
        text_sample = handle.read(SNIFF_BYTES)
    dialect = sniff_dialect(text_sample, unit.path.suffix.lower())
    dialect["encoding"] = encoding_label
    return _convert_text(con, unit, readable, dialect, output, ingested_at, limits, "csv")


def _convert_text(con, unit, readable: Path, dialect, output, ingested_at, limits, source_format) -> ConversionResult:
    with readable.open("r", encoding="utf-8", newline="") as handle:
        try:
            header = next(csv.reader(handle, delimiter=dialect["delimiter"], quotechar=dialect["quote"]))
        except StopIteration:
            raise FileRejected("file has no header row")
        except csv.Error as exc:
            raise FileRejected(f"cannot parse header: {exc}")
    if len(header) > limits.max_columns:
        raise FileRejected(f"file has {len(header)} columns, over the {limits.max_columns} limit")
    if not any(str(h).strip() for h in header):
        raise FileRejected("header row is empty")

    pairs = clean_column_names(header)
    clean_names = [clean for _, clean in pairs]
    mapping = {clean: source for source, clean in pairs}
    columns_sql = "{" + ", ".join(f"{_lit(n)}: 'VARCHAR'" for n in clean_names) + "}"

    # An explicit all-text schema makes a row with the wrong number of fields an error
    # instead of letting the parser reshape the file.
    select_sql = (
        f"SELECT *, {_lineage_select(unit.tenant_id, unit.dataset, unit.source_file, ingested_at)} "
        f"FROM read_csv({_lit(str(readable))}, header = true, columns = {columns_sql}, "
        f"delim = {_lit(dialect['delimiter'])}, quote = {_lit(dialect['quote'])}, "
        f"strict_mode = true, hive_partitioning = false)"
    )
    try:
        rows = _write_parquet(con, select_sql, output, _metadata(unit, source_format, mapping, dialect))
    except duckdb.Error as exc:
        detail = str(exc).splitlines()[0]
        if "sniffing" in detail or "Expected Number of Columns" in detail:
            detail = "rows do not all have the same number of fields as the header"
        raise FileRejected(f"cannot parse as {source_format}: {detail}")
    return ConversionResult(output, rows, source_format, mapping, dialect)


def _json_text(column: str) -> str:
    """Unwrap a JSON value to text: strings lose their quotes, numbers keep source digits."""
    return f"json_extract_string({_q(column)}, '$')"


def _convert_json(con, unit, output, ingested_at, limits) -> ConversionResult:
    path = _lit(str(unit.path))
    fmt = "newline_delimited" if unit.path.suffix.lower() in {".jsonl", ".ndjson"} else "array"
    if fmt == "array":
        with unit.path.open("rb") as handle:
            first = handle.read(1).lstrip()
            if not first:
                handle.seek(0)
            head = handle.read(4096).lstrip()
        if not (first == b"[" or head[:1] == b"["):
            fmt = "newline_delimited"  # a .json file holding one object per line
    try:
        names = [
            row[0]
            for row in con.execute(
                f"DESCRIBE SELECT * FROM read_json({path}, format = '{fmt}', maximum_depth = 1, hive_partitioning = false)"
            ).fetchall()
        ]
        if not names:
            raise FileRejected("JSON has no columns")
        if len(names) > limits.max_columns:
            raise FileRejected(f"JSON has {len(names)} columns, over the {limits.max_columns} limit")
        pairs = clean_column_names(names)
        columns_sql = "{" + ", ".join(f"{_lit(n)}: 'JSON'" for n in names) + "}"
        select_cols = ", ".join(f"{_json_text(source)} AS {_q(clean)}" for source, clean in pairs)
        mapping = {clean: source for source, clean in pairs}
        dialect: Dict[str, object] = {"format": fmt}
        select_sql = (
            f"SELECT {select_cols}, "
            f"{_lineage_select(unit.tenant_id, unit.dataset, unit.source_file, ingested_at)} "
            f"FROM read_json({path}, format = '{fmt}', columns = {columns_sql}, hive_partitioning = false)"
        )
        rows = _write_parquet(con, select_sql, output, _metadata(unit, "json", mapping, dialect))
    except duckdb.Error as exc:
        raise FileRejected(f"cannot parse as JSON: {str(exc).splitlines()[0]}")
    return ConversionResult(output, rows, "json", mapping, dialect)


def _convert_parquet(con, unit, output, ingested_at, limits) -> ConversionResult:
    path = _lit(str(unit.path))
    try:
        described = con.execute(f"DESCRIBE SELECT * FROM read_parquet({path}, hive_partitioning = false)").fetchall()
        if not described:
            raise FileRejected("Parquet file has no columns")
        if len(described) > limits.max_columns:
            raise FileRejected(f"Parquet has {len(described)} columns, over the {limits.max_columns} limit")
        pairs = clean_column_names([row[0] for row in described])
        select_cols = ", ".join(f"{_q(source)} AS {_q(clean)}" for source, clean in pairs)
        mapping = {clean: source for source, clean in pairs}
        select_sql = (
            f"SELECT {select_cols}, "
            f"{_lineage_select(unit.tenant_id, unit.dataset, unit.source_file, ingested_at)} "
            f"FROM read_parquet({path}, hive_partitioning = false)"
        )
        rows = _write_parquet(con, select_sql, output, _metadata(unit, "parquet", mapping, {}))
    except duckdb.Error as exc:
        raise FileRejected(f"cannot read Parquet: {str(exc).splitlines()[0]}")
    return ConversionResult(output, rows, "parquet", mapping, {})
