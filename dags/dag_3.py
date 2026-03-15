from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.email import EmailOperator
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
    dag_id="dag_3_load_gold",
    default_args=DEFAULT_ARGS,
    description="Silver → Gold",
    schedule="@daily",
    start_date=datetime(2026, 3, 15),
    catchup=False,
    tags=["radiology", "medallion", "capstone"],
) as dag:
    wait_silver = ExternalTaskSensor(
        task_id="wait_for_silver",
        external_dag_id="dag_2_load_silver",
        external_task_id="silver_load_complete",
        timeout=3600,
        poke_interval=60,
    )
    with TaskGroup("gold_transform") as gold_transform:
        load_dims = SnowflakeOperator(
            task_id="load_dimensions",
            snowflake_conn_id="snowflake_default",
            sql="sql/gold/load_dimensions.sql",
        )
        load_facts = SnowflakeOperator(
            task_id="load_facts",
            snowflake_conn_id="snowflake_default",
            sql="sql/gold/load_facts.sql",
        )
        load_dims >> load_facts
    with TaskGroup("reporting") as reporting:
        success_report = SnowflakeOperator(
            task_id="daily_summary_report",
            snowflake_conn_id="snowflake_default",
            sql="sql/gold/daily_summary_report.sql",
        )
        send_success_email = EmailOperator(
            task_id="send_success_email",
            to="usha.lamgade@mbust.edu.np",
            subject="Gold Process Success",
            html_content="<p>Gold layer ETL completed successfully.</p>",
        )
        success_report >> send_success_email
    wait_silver >> gold_transform >> reporting