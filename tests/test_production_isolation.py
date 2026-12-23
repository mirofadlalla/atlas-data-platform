"""Production code must not depend on demo material, and an empty landing zone must fail loudly."""

import ast
import sys
import unittest
from pathlib import Path
from unittest import mock

TESTS_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = TESTS_DIR.parent
for p in (str(PROJECT_ROOT), str(PROJECT_ROOT / "scripts")):
    if p not in sys.path:
        sys.path.insert(0, p)

PRODUCTION_DIRS = ("ingestion", "quality", "transform", "serving", "scripts", "orchestration", "api", "migrations")
FORBIDDEN_NAMES = ("generate_data", "examples")


def _production_files():
    for d in PRODUCTION_DIRS:
        yield from (PROJECT_ROOT / d).rglob("*.py")


class TestProductionDoesNotUseDemo(unittest.TestCase):
    def test_no_production_module_imports_the_examples_package(self):
        offenders = []
        for path in _production_files():
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                modules = []
                if isinstance(node, ast.Import):
                    modules = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    modules = [node.module or ""]
                if any(m.split(".")[0] in FORBIDDEN_NAMES for m in modules):
                    offenders.append(f"{path.relative_to(PROJECT_ROOT)}: {modules}")
        self.assertEqual(offenders, [])

    def test_production_dag_folder_has_no_data_generation(self):
        for path in (PROJECT_ROOT / "orchestration" / "dags").glob("*.py"):
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("generate_data", text, path.name)
            self.assertNotIn("synthetic", text.lower(), path.name)

    def test_default_landing_zone_is_not_the_demo_folder(self):
        import ingest_bronze
        self.assertEqual(ingest_bronze.DATA_DIR.name, "landing")
        self.assertNotIn("examples", ingest_bronze.DATA_DIR.parts)


class TestReadersUseSnapshots(unittest.TestCase):
    """Nothing may go back to choosing "the latest file/profile/output by time"; snapshot_reader is the one place."""

    # name -> files allowed to refer to it
    ALLOWED = {
        "get_previous_successful_output": {
            "transform/silver/schema_registry.py",   # the definition
            "transform/silver/pipeline.py",          # Silver's own idempotency: only the latest output still exists on S3
            "scripts/snapshot_reader.py",            # the readers' entry point
        },
        "get_latest_success_manifests": set(),
        "get_latest_profile": set(),
    }

    def test_time_based_selectors_are_gone_or_confined(self):
        offenders = []
        for path in _production_files():
            rel = path.relative_to(PROJECT_ROOT).as_posix()
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                name = node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) \
                    else node.name if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) else None
                if name in self.ALLOWED and rel not in self.ALLOWED[name]:
                    offenders.append(f"{rel}: {name}")
        self.assertEqual(sorted(set(offenders)), [])

    def test_the_readers_go_through_snapshot_reader(self):
        for script in ("classify_bronze", "resolve_contracts", "build_catalog", "load_clickhouse", "evaluate_serving"):
            with self.subTest(script=script):
                text = (PROJECT_ROOT / "scripts" / f"{script}.py").read_text(encoding="utf-8")
                self.assertIn("from snapshot_reader import", text)


class TestEmptyLandingZoneFails(unittest.TestCase):
    def _run_main(self, landing: Path):
        import ingest_bronze
        finish = mock.Mock()
        with mock.patch.object(ingest_bronze, "get_s3_client", return_value=mock.Mock()), \
             mock.patch.object(ingest_bronze, "ensure_manifest_table"), \
             mock.patch.object(ingest_bronze, "ensure_bucket_exists"), \
             mock.patch.object(ingest_bronze, "start_ingestion_run"), \
             mock.patch.object(ingest_bronze, "finish_ingestion_run", finish):
            with self.assertRaises(SystemExit) as ctx:
                ingest_bronze.main(run_id="run_empty", data_dir=landing)
        return ctx.exception.code, finish

    def test_empty_landing_directory_marks_the_run_failed(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            code, finish = self._run_main(Path(tmp))
        self.assertEqual(code, 1)
        finish.assert_called_once()
        kwargs = finish.call_args.kwargs
        self.assertEqual(kwargs["status"], "FAILED")
        self.assertEqual(kwargs["expected_file_count"], 0)
        self.assertIn("No ingestible files", kwargs["error_summary"])

    def test_landing_with_only_unsupported_files_also_fails(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            tenant = Path(tmp) / "tenant_id=acme"
            tenant.mkdir()
            (tenant / "notes.docx").write_bytes(b"not tabular")
            code, finish = self._run_main(Path(tmp))
        self.assertEqual(code, 1)
        self.assertEqual(finish.call_args.kwargs["status"], "FAILED")

    def test_missing_landing_directory_is_a_clear_error(self):
        import ingest_bronze
        with self.assertRaises(FileNotFoundError):
            ingest_bronze.main(run_id="r", data_dir=PROJECT_ROOT / "does" / "not" / "exist")


if __name__ == "__main__":
    unittest.main()
