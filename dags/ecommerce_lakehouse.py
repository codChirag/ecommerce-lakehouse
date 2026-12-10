"""Airflow orchestration for the local/AWS-compatible lakehouse pipeline."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="ecommerce_lakehouse",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "data-engineering", "retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["pyspark", "delta", "lakehouse"],
) as dag:
    generate = BashOperator(
        task_id="generate_raw_data",
        bash_command="docker compose run --rm jobs python -m src.ingestion.generate_data --days 1 --clean",
    )
    upload = BashOperator(
        task_id="upload_raw_data",
        bash_command="docker compose run --rm jobs python -m src.ingestion.upload_raw",
    )
    bronze = BashOperator(
        task_id="load_bronze",
        bash_command="docker compose run --rm jobs python -m src.ingestion.bronze_load",
    )
    silver = BashOperator(
        task_id="build_silver",
        bash_command="docker compose run --rm jobs python -m src.transform.silver_transform",
    )
    gold = BashOperator(
        task_id="build_gold",
        bash_command="docker compose run --rm jobs python -m src.transform.gold_build",
    )
    quality = BashOperator(
        task_id="quality_gate",
        bash_command="docker compose run --rm jobs python -m src.quality.run_checks",
    )

    generate >> upload >> bronze >> silver >> gold >> quality
