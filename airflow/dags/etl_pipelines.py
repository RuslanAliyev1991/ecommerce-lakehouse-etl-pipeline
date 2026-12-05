from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.common.sql.sensors.sql import SqlSensor
import pendulum

local_tz = pendulum.timezone("Asia/Baku")
default_args = {
    "owner": "Ruslan",
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
    "depends_on_past": False
}
with DAG(
    dag_id="my_etl_pipeline_ECommerce",
    start_date= pendulum.datetime(2026, 12, 3, tz=local_tz),
    schedule_interval='0 1 * * *',
    is_paused_upon_creation=True,
    catchup= False,
    default_args = default_args,
    tags = ["RealTime"]

) as mydag:

    kafka_to_bronze = BashOperator(
        task_id="kafka_to_bronze",
        bash_command="python3 /opt/airflow/spark_app/etl_pipelines/0_kafka_to_bronze.py --processing_date '{{ data_interval_start.in_timezone('Asia/Baku') }}'"
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command="python3 /opt/airflow/spark_app/etl_pipelines/1_bronze_to_silver.py --processing_date '{{ data_interval_start.in_timezone('Asia/Baku') }}'"
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command="python3 /opt/airflow/spark_app/etl_pipelines/2_silver_to_gold.py"
    )

    gold_to_datamart = BashOperator(
        task_id="gold_to_datamart",
        bash_command="python3 /opt/airflow/spark_app/etl_pipelines/3_gold_to_datamart.py"
    )

    kafka_to_bronze >> bronze_to_silver >> silver_to_gold >> gold_to_datamart
    
