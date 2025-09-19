# Dans votre dags/train_flight_delay_models_dag.py
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
import pendulum
import os

# === Définition des chemins et variables d'environnement ===
SCRIPT_DIR = "/opt/airflow/scripts"
# Chemin vers le script d'entraînement (inchangé)
TRAIN_RF_MODEL_SCRIPT_PATH = os.path.join(SCRIPT_DIR, "train_random_forest_model.py")
# Chemin vers le nouveau script de prédiction
PREDICT_RF_MODEL_SCRIPT_PATH = os.path.join(SCRIPT_DIR, "predict_flight_delay_model.py")

# Configuration des variables d'environnement pour le script Python (passées aux tâches)
DB_HOST = os.getenv("DB_HOST", "db")
DB_NAME = os.getenv("DB_NAME", "flight_data_db")
DB_USER = os.getenv("DB_USER", "user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")


with DAG(
    dag_id="train_flight_delay_models",
    start_date=pendulum.datetime(2025, 6, 28, tz="UTC"),
    schedule_interval=None,
    catchup=False,
    tags=["ml", "model_training", "prediction", "flight_delay", "random_forest"],
    description="DAG pour entraîner et appliquer les modèles de prédiction des retards de vol",
) as dag:

    # Tâche pour entraîner le modèle RandomForest (inchangée)
    train_random_forest_model_task = BashOperator(
        task_id="train_random_forest_model_task",
        bash_command=f"python {TRAIN_RF_MODEL_SCRIPT_PATH}",
        env={
            "AIRFLOW_HOME": "/opt/airflow",
            "DB_HOST": DB_HOST,
            "DB_NAME": DB_NAME,
            "DB_USER": DB_USER,
            "DB_PASSWORD": DB_PASSWORD
        },
    )

    # Nouvelle tâche pour appliquer le modèle et faire des prédictions
    predict_flight_delay_task = BashOperator(
        task_id="predict_flight_delay_task",
        bash_command=f"python {PREDICT_RF_MODEL_SCRIPT_PATH}",
        env={
            "AIRFLOW_HOME": "/opt/airflow",
            "DB_HOST": DB_HOST,
            "DB_NAME": DB_NAME,
            "DB_USER": DB_USER,
            "DB_PASSWORD": DB_PASSWORD
        },
    )

    # Définir l'ordre des tâches : l'entraînement doit précéder la prédiction
    train_random_forest_model_task >> predict_flight_delay_task
