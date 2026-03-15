from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.task_group import TaskGroup

DEFAULT_ARGS = {
    "owner": "usha",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": ["usha.lamgade@mbust.edu.np"],
    "email_on_failure": True,
    "email_on_retry": False,
}

with DAG(
    dag_id="dag_2_load_silver",
    default_args=DEFAULT_ARGS,
    description="Bronze → Silver",
    schedule="@daily",
    start_date=datetime(2026, 3, 15),
    catchup=False,
    tags=["radiology", "medallion", "capstone"],
) as dag:
    wait_bronze = ExternalTaskSensor(
        task_id="wait_for_bronze",
        external_dag_id="dag_1_load_bronze",
        external_task_id="bronze_load_complete",
        timeout=3600,
        poke_interval=60,
    )
    with TaskGroup("silver_stage") as silver_stage:
        stage_cases = SnowflakeOperator(
            task_id="stage_cases",
            snowflake_conn_id="snowflake_default",
            sql="sql/silver/stage_cases.sql",
        )
        stage_events = SnowflakeOperator(
            task_id="stage_events",
            snowflake_conn_id="snowflake_default",
            sql="sql/silver/stage_events.sql",
        )
        stage_exams = SnowflakeOperator(
            task_id="stage_exams",
            snowflake_conn_id="snowflake_default",
            sql="sql/silver/stage_exams.sql",
        )
    silver_complete = EmptyOperator(task_id="silver_load_complete")
    wait_bronze >> silver_stage >> silver_complete