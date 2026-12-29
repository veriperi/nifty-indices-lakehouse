"""
Weekly orchestration of the full pipeline. Each stage is its own task, so a failed
data-quality check in silver stops the DAG there instead of pushing bad data into gold.

Set an Airflow Variable `project_root` to the repo path. Tasks run `python -m ...` from there.
(Optional stage: this repo works fully without Airflow; run the commands in the README by hand.)
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5)}

CD = "cd {{ var.value.project_root }} && "

with DAG(
    dag_id="nifty_indices_medallion_pipeline",
    default_args=default_args,
    description="Bronze -> silver -> gold -> CSV export for NSE index minute data",
    schedule_interval="@weekly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["nifty", "medallion", "spark"],
) as dag:
    bronze = BashOperator(task_id="land_to_bronze", bash_command=CD + "python -m src.ingestion.land_to_bronze")
    silver = BashOperator(task_id="bronze_to_silver", bash_command=CD + "python -m src.transformations.bronze_to_silver")
    gold = BashOperator(task_id="silver_to_gold", bash_command=CD + "python -m src.transformations.silver_to_gold")
    export = BashOperator(task_id="export_gold_csv", bash_command=CD + "python -m src.export.export_gold_csv")

    bronze >> silver >> gold >> export
