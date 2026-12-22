"""Tests for the atlas_bronze_pipeline Airflow DAG structure and gate callables."""

from datetime import timedelta
import importlib.util
from pathlib import Path
import sys
import tempfile
import types
import unittest

try:
    from airflow.models import DagBag

    HAS_AIRFLOW = True
except ImportError:
    DagBag = None
    HAS_AIRFLOW = False

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from quality.bronze.validation_report import CheckFailure, ValidationReport  # noqa: E402


def _resolve_dag_folder() -> Path:
    for candidate in (PROJECT_ROOT / "orchestration" / "dags", PROJECT_ROOT / "dags"):
        if candidate.exists():
            return candidate
    raise FileNotFoundError("Could not locate Airflow DAG folder")


def _load_pipeline_module():
    dag_file = _resolve_dag_folder() / "atlas_bronze_pipeline.py"

    def _exec_dag_file():
        spec = importlib.util.spec_from_file_location("atlas_bronze_pipeline_test_mod", dag_file)
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)
        return module

    if HAS_AIRFLOW:
        return _exec_dag_file()

    saved = {
        name: sys.modules.get(name)
        for name in (
            "airflow",
            "airflow.exceptions",
            "airflow.operators",
            "airflow.operators.bash",
            "airflow.operators.python",
        )
    }
    try:
        airflow_mod = types.ModuleType("airflow")
        exc_mod = types.ModuleType("airflow.exceptions")
        ops_mod = types.ModuleType("airflow.operators")
        bash_mod = types.ModuleType("airflow.operators.bash")
        py_mod = types.ModuleType("airflow.operators.python")

        class _StubFailException(Exception):
            pass

        class _StubDAG:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        class _StubOperator:
            def __init__(self, **kwargs):
                self.kwargs = kwargs

            def __rshift__(self, other):
                return other

        airflow_mod.DAG = _StubDAG
        exc_mod.AirflowFailException = _StubFailException
        bash_mod.BashOperator = _StubOperator
        py_mod.PythonOperator = _StubOperator

        sys.modules["airflow"] = airflow_mod
        sys.modules["airflow.exceptions"] = exc_mod
        sys.modules["airflow.operators"] = ops_mod
        sys.modules["airflow.operators.bash"] = bash_mod
        sys.modules["airflow.operators.python"] = py_mod

        return _exec_dag_file()
    finally:
        for name, mod in saved.items():
            if mod is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = mod


@unittest.skipUnless(HAS_AIRFLOW, "apache-airflow is not installed in this environment")
class TestAirflowBronzeDag(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dag_bag = DagBag(dag_folder=str(_resolve_dag_folder()), include_examples=False)

    def test_no_dag_import_errors(self):
        self.assertEqual(self.dag_bag.import_errors, {})

    def test_bronze_pipeline_structure_and_policies(self):
        dag = self.dag_bag.get_dag("atlas_bronze_pipeline")
        self.assertIsNotNone(dag)
        self.assertFalse(dag.catchup)
        self.assertEqual(dag.max_active_runs, 1)
        self.assertEqual(dag.dagrun_timeout, timedelta(minutes=45))

        expected_tasks = [
            "stage_uploads",
            "ingest_bronze",
            "bronze_validation",
            "persist_validation_report",
            "silver_gate",
            "build_contracts",
            "silver_transform",
            "silver_validation",
            "load_clickhouse",
            "refresh_catalog",
            "evaluate_serving",
        ]
        self.assertEqual(set(dag.task_ids), set(expected_tasks))

        for task_id in expected_tasks:
            task = dag.get_task(task_id)
            self.assertEqual(task.retries, 0 if task_id == "silver_gate" else 2)
            self.assertEqual(task.retry_delay, timedelta(seconds=30))
            self.assertIsNotNone(task.execution_timeout)
            self.assertIsNotNone(task.on_failure_callback)

        self.assertIn('--run-id "{{ run_id }}"', dag.get_task("ingest_bronze").bash_command)
        val_cmd = dag.get_task("bronze_validation").bash_command
        self.assertIn('--run-id "{{ run_id }}"', val_cmd)
        self.assertIn("--no-fail-on-error", val_cmd)
        self.assertIn("--output-json", val_cmd)

        silver_tx_cmd = dag.get_task("silver_transform").bash_command
        self.assertIn('--run-id "{{ run_id }}"', silver_tx_cmd)
        self.assertIn("--mode transform", silver_tx_cmd)

        silver_val_cmd = dag.get_task("silver_validation").bash_command
        self.assertIn('--run-id "{{ run_id }}"', silver_val_cmd)
        self.assertIn("--mode validate", silver_val_cmd)

        self.assertEqual(dag.get_task("stage_uploads").upstream_task_ids, set())   # starts from real uploads
        self.assertEqual(dag.get_task("stage_uploads").downstream_task_ids, {"ingest_bronze"})
        self.assertEqual(dag.get_task("ingest_bronze").upstream_task_ids, {"stage_uploads"})
        self.assertNotIn("generate_data", dag.task_ids)
        self.assertEqual(dag.get_task("ingest_bronze").downstream_task_ids, {"bronze_validation"})
        self.assertEqual(dag.get_task("bronze_validation").downstream_task_ids, {"persist_validation_report"})
        self.assertEqual(dag.get_task("persist_validation_report").downstream_task_ids, {"silver_gate"})
        self.assertEqual(dag.get_task("silver_gate").downstream_task_ids, {"build_contracts"})
        self.assertEqual(dag.get_task("build_contracts").downstream_task_ids, {"silver_transform"})
        self.assertEqual(dag.get_task("silver_transform").downstream_task_ids, {"silver_validation"})
        self.assertEqual(dag.get_task("silver_validation").downstream_task_ids, {"load_clickhouse"})
        self.assertEqual(dag.get_task("load_clickhouse").downstream_task_ids, {"refresh_catalog"})
        self.assertEqual(dag.get_task("refresh_catalog").downstream_task_ids, {"evaluate_serving"})
        self.assertEqual(dag.get_task("evaluate_serving").downstream_task_ids, set())


class _FakeRepo:
    def __init__(self):
        self.saved = []
        self.latest_status = None

    def save_validation_report(self, report, attempt_number=1):
        self.saved.append((report, attempt_number))
        self.latest_status = {
            "validation_run_id": report.validation_run_id,
            "status": report.status,
            "attempt_number": attempt_number,
            "expected_files": report.expected_files,
            "actual_files": report.actual_files,
            "missing_files_count": len(report.missing_files),
            "unexpected_files_count": len(report.unexpected_files),
            "failed_checks_count": report.failed_checks_count,
            "total_rows": report.total_rows,
        }
        return report.validation_run_id

    def get_latest_validation_status(self, run_id):
        return self.latest_status


class _FakeTaskInstance:
    def __init__(self, xcom_value=None, try_number=1):
        self._xcom_value = xcom_value
        self.try_number = try_number

    def xcom_pull(self, task_ids=None):
        return self._xcom_value


class _FakeDagRun:
    def __init__(self, run_id, bronze_try_number=1):
        self.run_id = run_id
        self._bronze_ti = _FakeTaskInstance(try_number=bronze_try_number)

    def get_task_instance(self, task_id):
        return self._bronze_ti if task_id == "bronze_validation" else None


class TestAirflowTaskLogic(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pipeline = _load_pipeline_module()

    def test_persist_and_silver_gate_pass_and_fail_closed(self):
        repo = _FakeRepo()
        report_failed = ValidationReport(
            validation_run_id="11111111-1111-1111-1111-111111111111",
            run_id="run_abc",
            status="FAILED",
            expected_files=2,
            actual_files=1,
            validated_files=1,
            missing_files=["bronze/missing.parquet"],
            failed_checks=[CheckFailure("MISSING_S3_OBJECTS", "Missing file")],
        )

        with tempfile.TemporaryDirectory() as tmp:
            report_file = Path(tmp) / "report.json"
            report_file.write_text(report_failed.to_json(), encoding="utf-8")
            persisted = self.pipeline.persist_validation_report_task(
                repo=repo,
                ti=_FakeTaskInstance(xcom_value=str(report_file), try_number=2),
                dag_run=_FakeDagRun("run_abc", bronze_try_number=2),
            )
            self.assertEqual(persisted["status"], "FAILED")
            self.assertEqual(persisted["attempt_number"], 2)
            self.assertEqual(len(repo.saved), 1)

        with self.assertRaises(self.pipeline.AirflowFailException):
            self.pipeline.silver_gate_task(repo=repo, dag_run=_FakeDagRun("run_abc"))

        repo.latest_status = None
        with self.assertRaises(self.pipeline.AirflowFailException):
            self.pipeline.silver_gate_task(repo=repo, dag_run=_FakeDagRun("run_abc"))

        report_passed = ValidationReport(
            validation_run_id="22222222-2222-2222-2222-222222222222",
            run_id="run_abc",
            status="PASSED",
            expected_files=2,
            actual_files=2,
            validated_files=2,
            total_rows=100,
        )
        with tempfile.TemporaryDirectory() as tmp:
            report_file = Path(tmp) / "report_ok.json"
            report_file.write_text(report_passed.to_json(), encoding="utf-8")
            self.pipeline.persist_validation_report_task(
                repo=repo,
                ti=_FakeTaskInstance(xcom_value=str(report_file), try_number=1),
                dag_run=_FakeDagRun("run_abc", bronze_try_number=3),
            )
        gate_res = self.pipeline.silver_gate_task(repo=repo, dag_run=_FakeDagRun("run_abc"))
        self.assertEqual(gate_res["status"], "PASSED")


if __name__ == "__main__":
    unittest.main()
