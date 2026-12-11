from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

# Default settings for all tasks
default_args = {
    "owner": "nivetha",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
}

# DAG Definition
with DAG(
    dag_id="banking_lakehouse_pipeline",
    description="Banking Lakehouse Bronze-Silver-Gold Pipeline",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=None,     # Manual trigger
    catchup=False,
    tags=["banking", "lakehouse", "aws"],
) as dag:

    # Task 1
    bronze_to_silver = GlueJobOperator(
        task_id="bronze_to_silver",
        job_name="banking_bronze_to_silver",
        region_name="us-east-1"
    )

    # Task 2
    silver_to_gold = GlueJobOperator(
        task_id="silver_to_gold",
        job_name="banking_silver_to_gold",
        region_name="us-east-1"
    )

    # Dependencies
    bronze_to_silver >> silver_to_gold