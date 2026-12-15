"""OPTIONAL e-commerce demo DAG. It is not loaded by the platform.

It only seeds the synthetic demo tenants into the landing zone; it does not ingest anything.
To use it, copy or symlink this file into ``orchestration/dags/`` and make sure ``./examples``
is mounted at ``/opt/airflow/examples`` (docker-compose does this). Then trigger
``atlas_demo_ecommerce_seed`` once, and run ``atlas_bronze_pipeline`` as usual.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="atlas_demo_ecommerce_seed",
    description="DEMO ONLY: write synthetic e-commerce tenants into the landing zone",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["atlas", "demo", "synthetic-data"],
) as dag:

    seed_demo_data = BashOperator(
        task_id="seed_demo_data",
        bash_command=(
            "python /opt/airflow/examples/ecommerce/generate_data.py "
            "--output-dir \"${ATLAS_LANDING_DIR:-/opt/airflow/data/landing}\""
        ),
        cwd="/opt/airflow",
    )
