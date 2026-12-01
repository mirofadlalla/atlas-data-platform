
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="atlas_generate_synthetic_data",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["atlas", "ingestion", "synthetic-data"],
) as dag:

    generate_data = BashOperator(
        task_id="generate_tenant_data",
        bash_command=(
            "python /opt/airflow/ingestion/generators/generate_data.py"
        ),
        cwd="/opt/airflow",
    )
