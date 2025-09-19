Rappel de l'Architecture des Répertoires
La structure des répertoires reste la même, car elle est déjà optimisée pour la séparation des scripts et des modèles.

/opt/airflow/
├── dags/
│   └── train_flight_delay_models_dag.py  (Votre fichier de définition du DAG générique)
├── scripts/
│   └── train_random_forest_model.py      (Votre script Python spécifique au modèle RandomForest)
├── models/
    └── flight_delay_random_forest_model.pkl  (Le modèle RandomForest entraîné sera sauvegardé ici)

