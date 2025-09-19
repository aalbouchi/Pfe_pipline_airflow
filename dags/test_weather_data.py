
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
import pendulum

with DAG(
    dag_id="get_weather_data_etl",
    start_date=pendulum.datetime(2025, 6, 28, tz="UTC"),
    schedule_interval=None,  # exécution manuelle
    catchup=False,
    tags=["weather", "etl", "postgres"],
    description="DAG pour exécuter le script get_weather_data.py",
) as dag:

    run_weather_script = BashOperator(
        task_id="run_weather_data",
        bash_command="python /opt/airflow/scripts/get_weather_data.py",
    )

