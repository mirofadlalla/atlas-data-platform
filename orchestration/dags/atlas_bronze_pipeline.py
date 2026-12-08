from datetime import datetime, timedelta
import json
import logging
from pathlib import Path
import sys

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# for _candidate in (Path(__file__).resolve().parents[1], Path(__file__).resolve().parents[2]):
#     if (_candidate / "quality").exists() and str(_candidate) not in sys.path:
#         sys.path.insert(0, str(_candidate))

from quality.bronze.manifest_repository import ManifestRepository  # noqa: E402
from quality.bronze.validation_report import ValidationReport  # noqa: E402

logger = logging.getLogger(__name__)

VALIDATION_REPORT_DIR = Path("/opt/airflow/data/bronze_temp/validation_reports")


def log_task_failure(context):
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    logger.error(
        "Task failed | dag_id=%s | task_id=%s | run_id=%s | try_number=%s | error=%s",
        ti.dag_id if ti else "unknown",
        ti.task_id if ti else "unknown",
        dag_run.run_id if dag_run else "unknown",
        ti.try_number if ti else "unknown",
        exc,
    )


def persist_validation_report_task(
    repo: ManifestRepository | None = None,
    **context,
) -> dict:
    """Persist structured Bronze validation report from XCom to PostgreSQL idempotently."""
    ti = context["ti"]
    dag_run = context["dag_run"]
    run_id = dag_run.run_id

    xcom_payload = ti.xcom_pull(task_ids="bronze_validation")
    if not xcom_payload:
        raise AirflowFailException(
            f"No validation report path or payload received from bronze_validation for run_id={run_id}"
        )

    if isinstance(xcom_payload, dict):
        report = ValidationReport.from_dict(xcom_payload)
    else:
        report_path = Path(str(xcom_payload).strip())
        if not report_path.exists():
            raise FileNotFoundError(
                f"Validation report file not found at '{report_path}' for run_id={run_id}"
            )
        report = ValidationReport.from_dict(
            json.loads(report_path.read_text(encoding="utf-8"))
        )

    if report.run_id != run_id:
        raise AirflowFailException(
            f"Validation report run_id='{report.run_id}' does not match DAG run_id='{run_id}'"
        )

    bronze_ti = dag_run.get_task_instance("bronze_validation") if dag_run else None
    attempt_number = bronze_ti.try_number if bronze_ti else ti.try_number

    repository = repo or ManifestRepository()
    validation_run_id = repository.save_validation_report(
        report,
        attempt_number=attempt_number,
    )
    logger.info(
        "Persisted validation report | run_id=%s | validation_run_id=%s | attempt=%s | status=%s",
        run_id,
        validation_run_id,
        attempt_number,
        report.status,
    )
    return {
        "validation_run_id": validation_run_id,
        "run_id": run_id,
        "attempt_number": attempt_number,
        "status": report.status,
    }


def silver_gate_task(
    repo: ManifestRepository | None = None,
    **context,
) -> dict:
    """Fail-closed gate verifying persisted Bronze validation status is PASSED."""
    dag_run = context["dag_run"]
    run_id = dag_run.run_id

    repository = repo or ManifestRepository()
    latest = repository.get_latest_validation_status(run_id)
    if not latest:
        raise AirflowFailException(
            f"Silver gate blocked: no persisted validation status found for run_id={run_id}"
        )

    if latest["status"] != "PASSED":
        raise AirflowFailException(
            "Silver gate blocked: Bronze validation status="
            f"{latest['status']} for run_id={run_id} "
            f"(failed_checks={latest['failed_checks_count']}, "
            f"missing_files={latest['missing_files_count']}, "
            f"unexpected_files={latest['unexpected_files_count']})"
        )

    logger.info(
        "Silver gate passed | run_id=%s | validation_run_id=%s | total_rows=%s",
        run_id,
        latest["validation_run_id"],
        latest["total_rows"],
    )
    return latest


default_args = {
    "owner": "atlas",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": log_task_failure,
}


with DAG(
    dag_id="atlas_bronze_pipeline",
    description="Generate, ingest, validate Bronze, and transform Silver data",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
    tags=["atlas", "bronze", "silver", "ingestion", "validation"],
) as dag:

    generate_data = BashOperator(
        task_id="generate_data",
        bash_command="python /opt/airflow/ingestion/generators/generate_data.py",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=5),
    )

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command='python /opt/airflow/scripts/ingest_bronze.py --run-id "{{ run_id }}"',
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=20),
    )

    bronze_validation = BashOperator(
        task_id="bronze_validation",
        bash_command=(
            'python /opt/airflow/scripts/verify_bronze.py '
            '--run-id "{{ run_id }}" '
            '--attempt-number "{{ ti.try_number }}" '
            '--no-fail-on-error '
            '--output-json "'
            + str(VALIDATION_REPORT_DIR)
            + "/report_{{ run_id | replace(':', '_') | replace('+', '_') | replace('/', '_') }}_{{ ti.try_number }}.json\""
        ),
        cwd="/opt/airflow",
        do_xcom_push=True,
        execution_timeout=timedelta(minutes=10),
    )

    persist_validation_report = PythonOperator(
        task_id="persist_validation_report",
        python_callable=persist_validation_report_task,
        execution_timeout=timedelta(minutes=5),
    )

    silver_gate = PythonOperator(
        task_id="silver_gate",
        python_callable=silver_gate_task,
        retries=0,
        execution_timeout=timedelta(minutes=5),
    )

    build_contracts = BashOperator(
        task_id="build_contracts",
        bash_command=(
            "python /opt/airflow/scripts/classify_bronze.py --all-tenants && "
            "python /opt/airflow/scripts/resolve_contracts.py --all-tenants"
        ),
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=10),
    )

    silver_transform = BashOperator(
        task_id="silver_transform",
        bash_command=(
            'python /opt/airflow/scripts/run_silver.py '
            '--run-id "{{ run_id }}" '
            '--attempt-number "{{ ti.try_number }}" '
            '--mode transform'
        ),
        env={"ATLAS_USE_CONTRACTS": "1"},
        append_env=True,
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=20),
    )

    silver_validation = BashOperator(
        task_id="silver_validation",
        bash_command=(
            'python /opt/airflow/scripts/run_silver.py '
            '--run-id "{{ run_id }}" '
            '--mode validate'
        ),
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=10),
    )

    load_clickhouse = BashOperator(
        task_id="load_clickhouse",
        bash_command="python /opt/airflow/scripts/load_clickhouse.py --all-tenants",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=10),
    )

    refresh_catalog = BashOperator(
        task_id="refresh_catalog",
        bash_command="python /opt/airflow/scripts/build_catalog.py --all-tenants",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=5),
    )

    evaluate_serving = BashOperator(
        task_id="evaluate_serving",
        bash_command="python /opt/airflow/scripts/evaluate_serving.py --all-tenants",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=10),
    )

    (
        generate_data
        >> ingest_bronze
        >> bronze_validation
        >> persist_validation_report
        >> silver_gate
        >> build_contracts
        >> silver_transform
        >> silver_validation
        >> load_clickhouse
        >> refresh_catalog
        >> evaluate_serving
    )
