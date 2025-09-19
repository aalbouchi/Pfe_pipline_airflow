
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='flight_data_collection',
    default_args=default_args,
    description='DAG pour collecter et préparer les données de vol et météo',
    schedule_interval=timedelta(days=1), # Exécute le DAG une fois par jour
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['flight_data', 'lufthansa', 'weather', 'data_prep'],
) as dag:
    # Tâche pour exécuter le script de statut de vol
    collect_status_task = BashOperator(
        task_id='collect_flight_status',
        bash_command='python /opt/airflow/scripts/get_flight_status.py',
    )

    # Tâche pour exécuter le script d'horaires de vol
    collect_schedules_task = BashOperator(
        task_id='collect_flight_schedules',
        bash_command='python /opt/airflow/scripts/get_flight_schedules.py',
    )

    # Tâche pour exécuter le script de données météo
    collect_weather_task = BashOperator(
        task_id='collect_weather_data',
        bash_command='python /opt/airflow/scripts/get_weather_data.py',
    )

    # Tâche pour préparer les données
    prepare_data_task = BashOperator(
        task_id='prepare_flight_data',
        bash_command='python /opt/airflow/scripts/prepare_data.py',
    )

    # Définir l'ordre des tâches
    collect_status_task >> collect_schedules_task
    [collect_schedules_task, collect_weather_task] >> prepare_data_task
