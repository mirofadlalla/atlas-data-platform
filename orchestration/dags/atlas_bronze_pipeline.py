from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)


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


default_args = {
    "owner": "atlas",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": log_task_failure,
}


with DAG(
    dag_id="atlas_bronze_pipeline",
    description="Generate, ingest, and validate Bronze data",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
    tags=["atlas", "phase-2", "bronze", "ingestion"],
) as dag:

    generate_data = BashOperator(
        task_id="generate_synthetic_data",
        bash_command="python /opt/airflow/ingestion/generators/generate_data.py",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=5),
    )

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command="python /opt/airflow/scripts/ingest_bronze.py",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=20),
    )

    verify_bronze = BashOperator(
        task_id="verify_bronze",
        bash_command="python /opt/airflow/scripts/verify_bronze.py",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=10),
    )

    verify_manifest = BashOperator(
        task_id="verify_manifest",
        bash_command="python /opt/airflow/scripts/verify_manifest.py",
        cwd="/opt/airflow",
        execution_timeout=timedelta(minutes=5),
    )

    generate_data >> ingest_bronze >> verify_bronze >> verify_manifest
