
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="atlas_bronze_pipeline",
    description="Generate synthetic data and ingest it into the Bronze data lake",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["atlas", "phase-2", "bronze", "ingestion"],
) as dag:

    generate_data = BashOperator(
        task_id="generate_synthetic_data",
        bash_command=(
            "python /opt/airflow/ingestion/generators/generate_data.py"
        ),
    )

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=(
            "python /opt/airflow/scripts/ingest_bronze.py"
        ),
    )

    verify_bronze = BashOperator(
        task_id="verify_bronze",
        bash_command=(
            "python /opt/airflow/scripts/verify_bronze.py"
        ),
    )

    generate_data >> ingest_bronze >> verify_bronze
