from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import snowflake.connector

PROJECT_DIR = os.getenv("HEALTHCARE_PROJECT_DIR", "/home/miky/healthcare-pipeline")
VENV_PYTHON = f"{PROJECT_DIR}/venv/bin/python"
DBT_BIN = f"{PROJECT_DIR}/venv/bin/dbt"

default_args = {
    "owner": "mudassar",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

def validate_warehouse_counts():
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "HEALTHCARE_DWH"),
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    )
    cur = conn.cursor()
    try:
        for table in [
            "CORE.DIM_PATIENT",
            "CORE.DIM_CONDITION",
            "CORE.FACT_ENCOUNTER",
            "CORE.FACT_CONDITION",
            "ANALYTICS.AGG_DAILY_VISITS",
            "ANALYTICS.AGG_COMMON_CONDITIONS",
        ]:
            cur.execute(f"SELECT COUNT(*) FROM HEALTHCARE_DWH.{table}")
            count = cur.fetchone()[0]
            print(f"{table}: {count} rows")
            if count == 0:
                raise ValueError(f"Validation failed: {table} has 0 rows")
    finally:
        cur.close()
        conn.close()

with DAG(
    dag_id="healthcare_pipeline",
    default_args=default_args,
    description="Daily batch ELT pipeline: FHIR -> PostgreSQL -> Databricks -> Snowflake -> dbt",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["healthcare", "fhir", "elt"],
) as dag:

    load_postgres = BashOperator(
        task_id="load_postgresql_bronze",
        bash_command=f"cd {PROJECT_DIR} && {VENV_PYTHON} ingestion/load_fhir.py",
    )

    run_databricks_job = BashOperator(
        task_id="run_databricks_silver_and_staging",
        bash_command=(
            f'databricks jobs run-now --job-id "$DATABRICKS_JOB_ID" '
            f'|| echo "Trigger Databricks notebook/job via CLI with DATABRICKS_HOST & DATABRICKS_TOKEN"'
        ),
    )

    run_dbt_build = BashOperator(
        task_id="dbt_build_models_and_tests",
        bash_command=f"cd {PROJECT_DIR}/dbt_healthcare && {DBT_BIN} build",
    )

    validate_counts = PythonOperator(
        task_id="validate_snowflake_counts",
        python_callable=validate_warehouse_counts,
    )

    load_postgres >> run_databricks_job >> run_dbt_build >> validate_counts
