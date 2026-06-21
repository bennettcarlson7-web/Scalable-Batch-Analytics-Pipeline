from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

PROJECT_ROOT = Path("/opt/airflow/project")

default_args = {
    "owner": "data-platform",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}

with DAG(
    dag_id="scalable_batch_analytics_pipeline",
    description="PySpark + Parquet + dbt medallion analytics pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["spark", "dbt", "medallion", "analytics"],
) as dag:
    start = EmptyOperator(task_id="start")

    with TaskGroup("spark_medallion") as spark_medallion:
        run_spark = BashOperator(
            task_id="run_incremental_spark_pipeline",
            bash_command=(
                f"cd {PROJECT_ROOT} && "
                "python -m spark.jobs.batch_pipeline "
                "--input data/raw/events --lake data/lake "
                "--state state/events_checkpoint.json --reports reports"
            ),
        )
        validate_silver = BashOperator(
            task_id="validate_silver_report",
            bash_command=(
                f"cd {PROJECT_ROOT} && "
                "python scripts/check_validation_report.py reports/silver_validation.json"
            ),
        )
        run_spark >> validate_silver

    with TaskGroup("dbt_analytics") as dbt_analytics:
        dbt_deps = BashOperator(
            task_id="dbt_deps",
            bash_command=f"cd {PROJECT_ROOT}/dbt && dbt deps --profiles-dir .",
        )
        dbt_build = BashOperator(
            task_id="dbt_build",
            bash_command=f"cd {PROJECT_ROOT}/dbt && dbt build --profiles-dir .",
        )
        dbt_deps >> dbt_build

    finish = EmptyOperator(task_id="finish")
    start >> spark_medallion >> dbt_analytics >> finish
