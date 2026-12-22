"""Tests for landing-zone discovery, the file gate and raw-faithful Bronze conversion.

No Postgres or S3 needed: the manifest functions and the S3 client are faked.
"""

from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
for extra in (PROJECT_ROOT, PROJECT_ROOT / "scripts"):
    if str(extra) not in sys.path:
        sys.path.insert(0, str(extra))

from ingestion.ingestors import landing  # noqa: E402
from ingestion.ingestors.landing import (  # noqa: E402
    FileRejected,
    GateLimits,
    LandedUnit,
    clean_column_names,
    clean_identifier,
    convert_to_parquet,
    discover,
    gate_check,
)

NOW = datetime(2026, 12, 6, tzinfo=timezone.utc)


def read_rows(parquet: Path, exclude="ingested_at"):
    with duckdb.connect() as con:
        cols = con.execute(
            f"DESCRIBE SELECT * EXCLUDE ({exclude}) FROM read_parquet(?)", [str(parquet)]
        ).fetchall()
        rows = con.execute(
            f"SELECT * EXCLUDE ({exclude}) FROM read_parquet(?)", [str(parquet)]
        ).fetchall()
    return [c[0] for c in cols], rows


def column_types(parquet: Path):
    with duckdb.connect() as con:
        return dict(
            (r[0], r[1])
            for r in con.execute("DESCRIBE SELECT * FROM read_parquet(?)", [str(parquet)]).fetchall()
        )


class TempDirCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.addCleanup(self._tmp.cleanup)

    def land(self, tenant, name, content: bytes) -> Path:
        path = self.tmp / "landing" / f"tenant_id={tenant}" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return path

    def convert(self, path: Path, tenant="acme", dataset=None, sheet=None):
        unit = LandedUnit(tenant, path, dataset or landing.clean_dataset_name(path.stem), sheet)
        gate_check(path, GateLimits())
        return convert_to_parquet(unit, self.tmp / "out" / f"{unit.dataset}.parquet", NOW, GateLimits())


class TestNames(unittest.TestCase):
    def test_snake_case_and_unicode(self):
        self.assertEqual(clean_identifier("Invoice ID"), "invoice_id")
        self.assertEqual(clean_identifier("orderDate"), "order_date")
        self.assertEqual(clean_identifier("Total (EGP)"), "total_egp")
        self.assertEqual(clean_identifier("الاسم الكامل"), "الاسم_الكامل")
        self.assertEqual(clean_identifier("2026 sales"), "c_2026_sales")

    def test_duplicates_empties_and_lineage_clash(self):
        pairs = clean_column_names(["Amount", "amount", "", "tenant_id", "Source File"])
        self.assertEqual(
            [clean for _, clean in pairs],
            ["amount", "amount_2", "column_3", "source_tenant_id", "source_source_file"],
        )
        self.assertEqual(len({c for _, c in pairs}), 5)


class TestGate(TempDirCase):
    def reason(self, path):
        with self.assertRaises(FileRejected) as ctx:
            gate_check(path, GateLimits(max_file_bytes=1000))
        return ctx.exception.reason

    def test_rejections_carry_reasons(self):
        self.assertIn("empty", self.reason(self.land("a", "e.csv", b"")))
        self.assertIn("unsupported", self.reason(self.land("a", "x.png", b"\x89PNG")))
        self.assertIn("archives", self.reason(self.land("a", "x.zip", b"PK\x03\x04")))
        self.assertIn("not a Parquet", self.reason(self.land("a", "x.parquet", b"hello world")))
        self.assertIn("not an .xlsx", self.reason(self.land("a", "x.xlsx", b"hello world")))
        self.assertIn("binary", self.reason(self.land("a", "x.csv", b"MZ\x90\x00binary")))
        self.assertIn("limit", self.reason(self.land("a", "big.csv", b"a,b\n" + b"1,2\n" * 1000)))

    def test_valid_csv_passes(self):
        gate_check(self.land("a", "ok.csv", b"a,b\n1,2\n"), GateLimits())


class TestTextConversion(TempDirCase):
    def test_leading_zeros_and_numbers_stay_text(self):
        result = self.convert(self.land("acme", "ids.csv", b"id,amount,when\n00123,10.50,2026-01-02\n00124,1e3,not a date\n"))
        cols, rows = read_rows(result.parquet_path)
        self.assertEqual(rows[0][:3], ("00123", "10.50", "2026-01-02"))
        self.assertEqual(rows[1][:3], ("00124", "1e3", "not a date"))
        types = column_types(result.parquet_path)
        self.assertTrue(all(types[c] == "VARCHAR" for c in ("id", "amount", "when")))

    def test_semicolon_bom_and_quoted_delimiter(self):
        data = "\ufeffName;Note\n\"Ali; Jr\";x\n".encode("utf-8")
        result = self.convert(self.land("acme", "semi.csv", data))
        self.assertEqual(result.dialect["delimiter"], ";")
        self.assertEqual(result.dialect["encoding"], "utf-8-sig")
        cols, rows = read_rows(result.parquet_path)
        self.assertEqual(cols[:2], ["name", "note"])
        self.assertEqual(rows[0][:2], ("Ali; Jr", "x"))

    def test_tab_and_pipe_delimiters(self):
        tsv = self.convert(self.land("acme", "t.tsv", b"a\tb\n1\t2\n"))
        pipe = self.convert(self.land("acme", "p.csv", b"a|b|c\n1|2|3\n4|5|6\n"))
        self.assertEqual(tsv.dialect["delimiter"], "\t")
        self.assertEqual(pipe.dialect["delimiter"], "|")

    def test_windows_1256_arabic(self):
        result = self.convert(self.land("acme", "ar.csv", "الاسم,المدينة\nعمر,القاهرة\n".encode("cp1256")))
        self.assertEqual(result.dialect["encoding"], "cp1256")
        cols, rows = read_rows(result.parquet_path)
        self.assertEqual(cols[:2], ["الاسم", "المدينة"])
        self.assertEqual(rows[0][:2], ("عمر", "القاهرة"))

    def test_utf16_with_bom(self):
        result = self.convert(self.land("acme", "u16.csv", "a,b\n1,2\n".encode("utf-16")))
        _, rows = read_rows(result.parquet_path)
        self.assertEqual(rows[0][:2], ("1", "2"))

    def test_source_column_named_tenant_id_cannot_override_lineage(self):
        result = self.convert(self.land("acme", "t.csv", b"tenant_id,qty\nevil,1\n"))
        cols, rows = read_rows(result.parquet_path)
        self.assertEqual(cols, ["source_tenant_id", "qty", "tenant_id", "dataset", "source_file"])
        self.assertEqual(rows[0], ("evil", "1", "acme", "t", "t.csv"))
        self.assertEqual(result.column_mapping["source_tenant_id"], "tenant_id")

    def test_folder_name_does_not_leak_as_hive_column(self):
        result = self.convert(self.land("acme", "h.csv", b"a,b\n1,2\n"))
        cols, _ = read_rows(result.parquet_path)
        self.assertEqual(cols.count("tenant_id"), 1)

    def test_ragged_rows_are_rejected_not_reshaped(self):
        with self.assertRaises(FileRejected) as ctx:
            self.convert(self.land("acme", "r.csv", b"a,b,c\n1,2\n3,4,5,6\n"))
        self.assertIn("same number of fields", ctx.exception.reason)

    def test_mapping_and_dialect_stored_in_parquet_metadata(self):
        result = self.convert(self.land("acme", "m.csv", b"Order ID,Total\n1,2\n"))
        with duckdb.connect() as con:
            kv = {
                k.decode(): v.decode()
                for k, v in con.execute(
                    "SELECT key, value FROM parquet_kv_metadata(?)", [str(result.parquet_path)]
                ).fetchall()
            }
        self.assertEqual(json.loads(kv["atlas.column_mapping"]), {"order_id": "Order ID", "total": "Total"})
        self.assertEqual(kv["atlas.source_format"], "csv")

    def test_row_limit_rejects_and_removes_output(self):
        path = self.land("acme", "rows.csv", b"a\n1\n2\n3\n")
        unit = LandedUnit("acme", path, "rows")
        out = self.tmp / "out" / "rows.parquet"
        with self.assertRaises(FileRejected):
            convert_to_parquet(unit, out, NOW, GateLimits(max_rows=2))
        self.assertFalse(out.exists())

    def test_column_limit(self):
        path = self.land("acme", "wide.csv", ("c" + ",c".join(str(i) for i in range(30)) + "\n").encode())
        with self.assertRaises(FileRejected):
            convert_to_parquet(LandedUnit("acme", path, "wide"), self.tmp / "o.parquet", NOW, GateLimits(max_columns=10))


class TestOtherFormats(TempDirCase):
    def test_json_lines_and_array(self):
        jl = self.convert(self.land("acme", "e.jsonl", b'{"id":"001","n":2,"o":{"a":1}}\n{"id":"002","n":3,"o":{"a":2}}\n'))
        arr = self.convert(self.land("acme", "a.json", b'[{"id":"001","flag":true,"nul":null}]'))
        _, rows = read_rows(jl.parquet_path)
        self.assertEqual(rows[0][:3], ("001", "2", '{"a":1}'))
        cols, rows = read_rows(arr.parquet_path)
        self.assertEqual(rows[0][:3], ("001", "true", None))
        self.assertTrue(all(t == "VARCHAR" for c, t in column_types(arr.parquet_path).items() if c != "ingested_at"))

    def test_parquet_keeps_native_types_and_cleans_names(self):
        path = self.land("acme", "typed.parquet", b"")
        with duckdb.connect() as con:
            con.execute(
                f"COPY (SELECT 'A1' AS \"Order Id\", 5 AS qty, DATE '2026-01-01' AS d) TO '{path}' (FORMAT PARQUET)"
            )
        result = self.convert(path)
        types = column_types(result.parquet_path)
        self.assertEqual((types["order_id"], types["qty"], types["d"]), ("VARCHAR", "INTEGER", "DATE"))
        self.assertEqual(result.column_mapping["order_id"], "Order Id")

    def test_excel_text_stays_text_and_sheets_split(self):
        from openpyxl import Workbook

        wb = Workbook()
        sales = wb.active
        sales.title = "Sales"
        sales.append(["sku", "qty", "when"])
        sales.append(["007", 3, datetime(2026, 1, 2)])
        sales.append(["008", 4.5, datetime(2026, 1, 3, 10, 30)])
        wb.create_sheet("Stores").append(["store"])
        wb["Stores"].append(["s1"])
        wb.create_sheet("Blank")
        path = self.tmp / "landing" / "tenant_id=acme" / "Book.xlsx"
        path.parent.mkdir(parents=True, exist_ok=True)
        wb.save(path)

        units = list(discover(self.tmp / "landing"))
        self.assertEqual(sorted(u.dataset for u in units), ["book__sales", "book__stores"])
        sales_unit = next(u for u in units if u.dataset == "book__sales")
        result = self.convert(path, dataset=sales_unit.dataset, sheet=sales_unit.sheet)
        _, rows = read_rows(result.parquet_path)
        self.assertEqual([r[:3] for r in rows], [("007", "3", "2026-01-02"), ("008", "4.5", "2026-01-03 10:30:00")])


class TestDiscovery(TempDirCase):
    def test_tenant_from_folder_and_ignored_paths(self):
        self.land("acme", "orders.csv", b"a\n1\n")
        plain = self.tmp / "landing" / "beta"
        plain.mkdir(parents=True)
        (plain / "Customers Q1.csv").write_bytes(b"a\n1\n")
        (plain / ".hidden.csv").write_bytes(b"a\n1\n")
        (self.tmp / "landing" / "rejected" / "acme").mkdir(parents=True)
        (self.tmp / "landing" / "rejected" / "acme" / "old.csv").write_bytes(b"a\n")
        found = {(u.tenant_id, u.dataset) for u in discover(self.tmp / "landing")}
        self.assertEqual(found, {("acme", "orders"), ("beta", "customers_q1")})


class TestIngestFileAndMain(TempDirCase):
    """Drive ingest_file/main with a fake manifest and S3 client."""

    def setUp(self):
        super().setUp()
        import ingest_bronze

        self.ib = ingest_bronze
        self.manifest = {}
        self.run_files = []
        self.uploads = []

        def get_record(tenant, dataset, checksum):
            return self.manifest.get((tenant, dataset, checksum))

        def record_manifest(**kw):
            record = {"id": len(self.manifest) + 1, **kw}
            self.manifest[(kw["tenant_id"], kw["dataset"], kw["checksum"])] = record
            return record["id"]

        class FakeS3:
            def __init__(inner):
                pass

            def upload_file(inner, path, bucket, key):
                self.uploads.append(key)

            def head_bucket(inner, Bucket):
                return {}

        patches = [
            mock.patch.object(ingest_bronze, "TEMP_DIR", self.tmp / "temp"),
            mock.patch.object(ingest_bronze, "get_manifest_record", get_record),
            mock.patch.object(ingest_bronze, "record_manifest", record_manifest),
            mock.patch.object(ingest_bronze, "record_run_file", lambda **kw: self.run_files.append(kw)),
            mock.patch.object(ingest_bronze, "start_ingestion_run", lambda **kw: None),
            mock.patch.object(ingest_bronze, "finish_ingestion_run", lambda **kw: self.finished.append(kw)),
            mock.patch.object(ingest_bronze, "ensure_manifest_table", lambda: None),
            mock.patch.object(ingest_bronze, "register_upload_artifact", lambda *a, **k: mock.Mock(id="artifact-1")),
            mock.patch.object(ingest_bronze, "link_manifest_artifact", lambda *a, **k: None),
            mock.patch.object(ingest_bronze, "snapshot_run", lambda run_id: []),
            mock.patch.object(ingest_bronze, "get_s3_client", lambda: FakeS3()),
        ]
        self.finished = []
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        self.s3 = FakeS3()

    def test_success_then_skipped_on_rerun(self):
        path = self.land("acme", "Orders.csv", b"Order ID,Total\n001,5\n")
        self.assertEqual(self.ib.ingest_file(path, "acme", run_id="r1", s3_client=self.s3), "SUCCESS")
        self.assertEqual(self.ib.ingest_file(path, "acme", run_id="r2", s3_client=self.s3), "SKIPPED")
        self.assertEqual(len(self.uploads), 1)
        self.assertIn("dataset=orders/", self.uploads[0])
        self.assertEqual([f["outcome"] for f in self.run_files], ["SUCCESS", "SKIPPED"])

    def test_rejected_file_records_failed_manifest_with_reason(self):
        path = self.land("acme", "bad.csv", b"a,b,c\n1,2\n")
        with self.assertRaises(FileRejected):
            self.ib.ingest_file(path, "acme", run_id="r1", s3_client=self.s3)
        record = next(iter(self.manifest.values()))
        self.assertEqual(record["status"], "FAILED")
        self.assertTrue(record["error_message"].startswith("REJECTED:"))
        self.assertEqual(self.uploads, [])

    def test_main_ingests_good_files_and_moves_rejected_ones(self):
        good = self.land("acme", "orders.csv", b"id\n1\n")
        bad = self.land("beta", "notes.png", b"\x89PNG")
        landing_dir = self.tmp / "landing"
        with mock.patch.object(self.ib, "ensure_bucket_exists", lambda *a, **k: None):
            with self.assertRaises(SystemExit):
                self.ib.main(run_id="run-x", data_dir=landing_dir)

        self.assertEqual(self.finished[-1]["status"], "PARTIAL_FAILURE")
        self.assertTrue(good.exists())
        self.assertFalse(bad.exists())
        moved = landing_dir / "rejected" / "beta" / "notes.png"
        self.assertTrue(moved.exists())
        reason = json.loads(Path(str(moved) + ".reason.json").read_text(encoding="utf-8"))
        self.assertIn("unsupported", reason["reason"])

        # the refused file is out of the landing zone, so the next run is clean
        with mock.patch.object(self.ib, "ensure_bucket_exists", lambda *a, **k: None):
            self.assertEqual(self.ib.main(run_id="run-y", data_dir=landing_dir), "run-y")


if __name__ == "__main__":
    unittest.main()
