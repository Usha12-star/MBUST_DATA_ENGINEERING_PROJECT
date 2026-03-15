from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.task_group import TaskGroup

DEFAULT_ARGS = {
    "owner": "usha",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": ["usha.lamgade@mbust.edu.np"],
    "email_on_failure": True,
    "email_on_retry": False,
}

# Path to CSV files inside the Airflow container (mounted from ./data)
RAW_DATA_DIR = Path("/opt/airflow/data/raw/data")


def upload_csvs_to_snowflake_stage(**context):
    """Upload cases.csv, events.csv, exams.csv to Snowflake internal stage bronze.radiology_stage."""
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    conn = hook.get_conn()
    cursor = conn.cursor()
    # Session must have a current database for PUT (stage is in bronze schema).
    database = hook.get_connection("snowflake_default").extra_dejson.get("database") or "MBUST_USHA_05"
    cursor.execute(f"CREATE DATABASE IF NOT EXISTS {database}")
    cursor.execute(f"USE DATABASE {database}")
    stage = "bronze.radiology_stage"
    for name in ("cases.csv", "events.csv", "exams.csv"):
        local_path = RAW_DATA_DIR / name
        if not local_path.exists():
            raise FileNotFoundError(f"CSV not found: {local_path}")
        # PUT uses file:// and absolute path; Snowflake expects files on the machine running the connector
        put_sql = f"PUT 'file://{local_path}' @{stage} AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
        cursor.execute(put_sql)
    cursor.close()
    conn.close()


with DAG(
    dag_id="dag_1_load_bronze",
    default_args=DEFAULT_ARGS,
    description="CSV → Bronze",
    schedule="@daily",
    start_date=datetime(2026, 3, 15),
    catchup=False,
    tags=["radiology", "medallion", "capstone"],
) as dag:
    init_stage = SnowflakeOperator(
        task_id="init_bronze_stage",
        snowflake_conn_id="snowflake_default",
        sql="sql/bronze/init_bronze_stage.sql",
    )
    upload_to_stage = PythonOperator(
        task_id="upload_raw_to_stage",
        python_callable=upload_csvs_to_snowflake_stage,
    )
    with TaskGroup("bronze_load") as bronze_load:
        load_cases = SnowflakeOperator(
            task_id="load_raw_cases",
            snowflake_conn_id="snowflake_default",
            sql="sql/bronze/load_raw_cases.sql",
        )
        load_events = SnowflakeOperator(
            task_id="load_raw_events",
            snowflake_conn_id="snowflake_default",
            sql="sql/bronze/load_raw_events.sql",
        )
        load_exams = SnowflakeOperator(
            task_id="load_raw_exams",
            snowflake_conn_id="snowflake_default",
            sql="sql/bronze/load_raw_exams.sql",
        )
    bronze_complete = EmptyOperator(task_id="bronze_load_complete")
    init_stage >> upload_to_stage >> bronze_load >> bronze_complete