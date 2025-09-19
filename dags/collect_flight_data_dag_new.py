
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
    dag_id='collect_flight_data_dag_new',
    default_args=default_args,
    description='DAG pour collecter, combiner les données de vol, collecter les données météo et préparer les données pour le modèle',
    schedule_interval='0 6 * * *',  # Tous les jours à 6h UTC = 7h CET (Tunisie)
    start_date=datetime(2025, 1, 1, 6, 0),  # Heure alignée avec le schedule
    catchup=False,
    tags=['flight_data', 'lufthansa', 'weather', 'data_pipeline', 'prediction_prep'],
) as dag:

    collect_status_task = BashOperator(
        task_id='collect_flight_status',
        bash_command='python /opt/airflow/scripts/get_flight_status.py',
    )

    collect_schedules_task = BashOperator(
        task_id='collect_flight_schedules',
        bash_command='python /opt/airflow/scripts/get_flight_schedules.py',
    )

    data_combined_task = BashOperator(
        task_id='combine_and_insert_flight_data',
        bash_command='python /opt/airflow/scripts/flight_data_combined.py',
    )


    collect_weather_task_j_3 = BashOperator(
        task_id='collect_weather_data_j_3',
        bash_command='python /opt/airflow/scripts/get_weather_data_j_3.py',
    )

    prepare_model_data_task_j_3 = BashOperator(
        task_id='prepare_model_data_j_3',
        bash_command='python /opt/airflow/scripts/prepare_model_data_j_3.py',
    )

    

    # Définir l’ordre des dépendances
    collect_status_task >> [collect_schedules_task,collect_weather_task_j_3]
    collect_schedules_task >> data_combined_task
    [data_combined_task, collect_weather_task_j_3] >> prepare_model_data_task_j_3

