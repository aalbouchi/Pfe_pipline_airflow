import pandas as pd
import re
import joblib
import os
import psycopg2 # Ajout de l'import pour la connexion à PostgreSQL
import numpy as np # Ajout de l'import pour numpy, déjà utilisé implicitement par pandas/sklearn

# === Configuration des variables d'environnement pour la base de données ===
# Ces variables seront passées par Airflow via le DAG
DB_HOST = os.getenv("DB_HOST", "db")
DB_NAME = os.getenv("DB_NAME", "flight_data_db")
DB_USER = os.getenv("DB_USER", "user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")

# --- Répertoire de travail persistant pour Airflow ---
AIRFLOW_HOME = os.getenv('AIRFLOW_HOME', '/opt/airflow')
MODEL_DIR = os.path.join(AIRFLOW_HOME, 'models') # Répertoire où le modèle entraîné est sauvegardé
PREDICTION_OUTPUT_DIR = os.path.join(AIRFLOW_HOME, 'data') # Répertoire pour sauvegarder les prédictions

# Assurez-vous que les répertoires existent
os.makedirs(MODEL_DIR, exist_ok=True)
os.makedirs(PREDICTION_OUTPUT_DIR, exist_ok=True)

# Nom spécifique du fichier modèle pour RandomForest
MODEL_FILENAME = "flight_delay_random_forest_model.pkl" # Doit correspondre au nom de sauvegarde du modèle
MODEL_PATH = os.path.join(MODEL_DIR, MODEL_FILENAME) # Chemin complet vers le fichier modèle

# Fonction pour convertir la durée ISO 8601 en minutes
def parse_duration(duration):
    """
    Convertit une durée au format 'PTnHnM' en minutes.
    Gère les valeurs non-chaînes ou NaN.
    """
    if pd.isna(duration) or not isinstance(duration, str):
        return None
    match = re.match(r'PT(?:(\d+)H)?(?:(\d+)M)?', duration)
    if match:
        hours = int(match.group(1) or 0)
        minutes = int(match.group(2) or 0)
        return hours * 60 + minutes
    return None

def get_db_connection():
    """
    Établit une connexion à la base de données PostgreSQL.
    Lève une exception en cas d'échec pour qu'Airflow puisse la gérer.
    """
    conn = None
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            database=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )
        print("✅ Connexion à la base de données PostgreSQL établie avec succès.")
        return conn
    except psycopg2.Error as e:
        print(f"❌ Erreur de connexion à la base de données PostgreSQL : {e}")
        raise

def fetch_data_for_prediction_from_db(): # Renommée pour la clarté (était fetch_training_data_from_db)
    """
    Récupère les données pour la prédiction depuis la base de données PostgreSQL (pour J-1).
    """
    conn = get_db_connection()
    if conn:
        try:
            query = """
            SELECT
                flight_date,
                airline_id,
                flight_number,
                departure_airport_code,
                arrival_airport_code,
                scheduled_departure_time_local,
                scheduled_arrival_time_local,
                total_journey_duration,
                scheduled_aircraft_code,
                dep_temperature_2m,
                dep_relative_humidity_2m,
                dep_dew_point_2m,
                dep_apparent_temperature,
                dep_pressure_msl,
                dep_surface_pressure,
                dep_precipitation,
                dep_rain,
                dep_snowfall,
                dep_weather_code,
                dep_cloud_cover,
                dep_wind_speed_10m,
                dep_wind_direction_10m,
                dep_wind_gusts_10m,
                departure_delay_minutes, -- Inclus pour l'évaluation si disponible
                is_delayed              -- Inclus pour l'évaluation si disponible
            FROM
                public.model_training_data -- Ou votre table de données à prédire si différente
            WHERE
                -- Exclure les valeurs NaN (comme dans le script d'entraînement)
                dep_temperature_2m::text != 'NaN'
                AND dep_relative_humidity_2m::text != 'NaN'
                AND dep_dew_point_2m::text != 'NaN'
                AND dep_apparent_temperature::text != 'NaN'
                AND dep_pressure_msl::text != 'NaN'
                AND dep_surface_pressure::text != 'NaN'
                -- Récupérer les données pour le jour J-1
                AND flight_date::date = CURRENT_DATE - INTERVAL '1 day'
            ORDER BY
                flight_date;
            """
            df = pd.read_sql(query, conn)
            print(f"✅ {len(df)} lignes de données récupérées de la base de données pour la prédiction (J-1).")
            return df
        except Exception as e:
            print(f"❌ Erreur lors de la récupération des données pour la prédiction : {e}")
            raise
        finally:
            if conn:
                conn.close()
    else:
        print("❌ Impossible de récupérer les données : connexion à la base de données échouée.")
        raise Exception("Impossible de récupérer les données : connexion à la base de données échouée.")


def run_flight_delay_prediction():
    """
    Fonction principale pour charger les données, prétraiter, charger le modèle
    et effectuer les prédictions.
    """
    print("🚀 Début de l'application du modèle de prédiction des retards de vol.")

    # 1. Charger les données à prédire depuis la base de données
    df_raw = fetch_data_for_prediction_from_db()

    if df_raw.empty:
        print("🛑 Aucune donnée à prédire ou erreur lors de la récupération. Arrêt du processus de prédiction.")
        return

    # Conserver les colonnes originales pour le fichier de sortie
    df_output = df_raw.copy()

    # 2. Prétraitement des données (doit être cohérent avec l'entraînement)
    df_raw["journey_duration_min"] = df_raw["total_journey_duration"].apply(parse_duration)

    # Définir les features utilisées par le modèle
    # Ces features doivent être exactement les mêmes que celles utilisées lors de l'entraînement
    features_for_model = [
        "journey_duration_min",
        "dep_temperature_2m", "dep_relative_humidity_2m", "dep_dew_point_2m",
        "dep_apparent_temperature", "dep_pressure_msl", "dep_surface_pressure",
        "dep_precipitation", "dep_rain", "dep_snowfall", "dep_weather_code",
        "dep_cloud_cover", "dep_wind_speed_10m", "dep_wind_direction_10m",
        "dep_wind_gusts_10m", "departure_delay_minutes" # departure_delay_minutes est une feature, pas la cible ici
    ]
    categorical_cols = ["airline_id", "departure_airport_code", "arrival_airport_code"]

    # Vérifier si 'is_delayed' est présent pour l'évaluation
    has_target = "is_delayed" in df_raw.columns

    # Sélectionner les colonnes pertinentes pour le modèle
    df_processed = df_raw[features_for_model + categorical_cols + (["is_delayed"] if has_target else [])].copy()

    # Imputation des valeurs manquantes numériques (cohérent avec l'entraînement)
    numeric_features_for_imputation = [col for col in features_for_model if col not in categorical_cols]
    for col in numeric_features_for_imputation:
        if col in df_processed.columns:
            df_processed[col] = pd.to_numeric(df_processed[col], errors='coerce')
            if df_processed[col].isnull().any():
                # Utiliser la moyenne des données d'entraînement si possible, sinon la moyenne actuelle
                # Pour un vrai pipeline MLOps, ces moyennes devraient être sauvegardées avec le modèle.
                mean_val = df_processed[col].mean()
                df_processed[col].fillna(mean_val, inplace=True)
                print(f"Imputation des NaN dans '{col}' avec la moyenne : {mean_val:.2f}")

    df_processed.replace([float('inf'), float('-inf')], pd.NA, inplace=True)
    df_processed.dropna(subset=["journey_duration_min", "departure_delay_minutes"], inplace=True)

    # Encodage One-Hot des variables catégorielles
    df_encoded = pd.get_dummies(df_processed, columns=categorical_cols)

    # 3. Charger le modèle entraîné
    if not os.path.exists(MODEL_PATH):
        print(f"❌ Erreur : Le fichier modèle n'a pas été trouvé à {MODEL_PATH}. Assurez-vous que le modèle a été entraîné et sauvegardé.")
        raise FileNotFoundError(f"Modèle non trouvé à {MODEL_PATH}")

    try:
        model = joblib.load(MODEL_PATH)
        print(f"✅ Modèle chargé depuis : {MODEL_PATH}")
    except Exception as e:
        print(f"❌ Erreur lors du chargement du modèle depuis {MODEL_PATH} : {e}")
        raise

    # 4. Préparer les données pour la prédiction (alignement des colonnes)
    # C'est crucial pour s'assurer que les colonnes de `X` correspondent aux features du modèle
    model_features = model.feature_names_in_ if hasattr(model, "feature_names_in_") else None

    if model_features is not None:
        # Ajouter les colonnes manquantes (qui étaient présentes à l'entraînement mais pas dans les données actuelles) avec 0
        for col in model_features:
            if col not in df_encoded.columns:
                df_encoded[col] = 0
        # Sélectionner et ordonner les colonnes selon l'ordre du modèle
        X_predict = df_encoded[model_features]
    else:
        # Fallback si le modèle n'a pas feature_names_in_ (moins robuste)
        print("⚠️ Le modèle ne contient pas 'feature_names_in_'. Tentative de prédiction avec les colonnes encodées. Risque d'incohérence.")
        X_predict = df_encoded.drop(columns=["is_delayed"]) if has_target else df_encoded

    if X_predict.empty:
        print("🛑 Les données sont vides après le pré-traitement final. Impossible d'effectuer des prédictions.")
        return

    print(f"Prêt à prédire sur {X_predict.shape[0]} échantillons avec {X_predict.shape[1]} features.")

    # 5. Effectuer les prédictions
    y_pred = model.predict(X_predict)
    y_prob = model.predict_proba(X_predict)[:, 1] # Probabilité de la classe 1 (retardé)

    print("✅ Prédictions effectuées.")
    print("Premières prédictions (0=à l'heure, 1=retardé) :", y_pred[:5])
    print("Probabilités de retard pour les premières prédictions :", y_prob[:5])

    # 6. Ajouter les prédictions et probabilités aux données originales
    df_output['predicted_is_delayed'] = y_pred
    df_output['prediction_probability'] = y_prob

    # 7. Si la vraie cible est disponible, évaluer le modèle
    if has_target:
        y_true = df_processed["is_delayed"]
        if not y_true.empty:
            from sklearn.metrics import classification_report, roc_auc_score, confusion_matrix
            print("\n--- Rapport de Classification sur les données prédites ---")
            print(classification_report(y_true, y_pred))

            try:
                roc_auc = roc_auc_score(y_true, y_prob)
                print(f"Score AUC-ROC (sur données prédites) : {roc_auc:.4f}")
            except Exception as e:
                print(f"Impossible de calculer l'AUC-ROC : {e}")

            cm = confusion_matrix(y_true, y_pred)
            print("\n--- Matrice de Confusion (sur données prédites) ---")
            print(cm)
            print("Matrice de confusion : [[Vrais Négatifs, Faux Positifs], [Faux Négatifs, Vrais Positifs]]")
        else:
            print("⚠️ La colonne 'is_delayed' est vide pour l'évaluation.")
    else:
        print("Pas de colonne 'is_delayed' présente pour l'évaluation des prédictions.")

    # 8. Sauvegarder les prédictions
    # Nom du fichier de sortie basé sur la date du jour
    today_date = pd.to_datetime('today').strftime('%Y%m%d')
    output_filename = f"flight_delay_predictions_{today_date}.csv"
    output_path = os.path.join(PREDICTION_OUTPUT_DIR, output_filename)

    try:
        df_output.to_csv(output_path, index=False)
        print(f"✅ Prédictions sauvegardées dans : {output_path}")
    except Exception as e:
        print(f"❌ Erreur lors de la sauvegarde des prédictions : {e}")
        raise

if __name__ == "__main__":
    run_flight_delay_prediction()
