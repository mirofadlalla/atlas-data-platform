
from datetime import datetime
from airflow.decorators import dag, task


@dag(
    dag_id="atlas_foundation_test",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["atlas", "foundation"],
)
def atlas_foundation_test():

    @task
    def verify_pipeline():
        print("Atlas Data Platform is ready!")
        print("Airflow orchestration is working.")

    verify_pipeline()


atlas_foundation_test()
