
from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="test_prepare_flight_data",
    start_date=pendulum.datetime(2025, 6, 28, tz="UTC"),
    schedule=None,  # Pour une exécution manuelle
    catchup=False,
    tags=["flight_data", "data_prep", "test"],
    doc_md="""
    ### DAG de Test pour la Tâche prepare_flight_data
    Ce DAG exécute uniquement la tâche de préparation des données, en lui passant la date d'exécution.
    """,
) as dag:
    prepare_data_task = BashOperator(
        task_id="prepare_flight_data",
        # {{ ds }} est une variable Jinja d'Airflow qui correspond à la date d'exécution au format AAAA-MM-JJ
        bash_command="python /opt/airflow/scripts/prepare_data.py --execution-date {{ ds }}",
    )
