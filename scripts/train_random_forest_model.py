import pandas as pd
import re
import psycopg2
import joblib
import os
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report, roc_auc_score, confusion_matrix

# === Configuration de la base de données PostgreSQL ===
DB_HOST = os.getenv("DB_HOST", "db")
DB_NAME = os.getenv("DB_NAME", "flight_data_db")
DB_USER = os.getenv("DB_USER", "user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "password")

# --- IMPORTANT : Définir un répertoire de travail persistant pour Airflow ---
# Cela assure qu'Airflow peut trouver et sauvegarder le modèle de manière fiable.
# Le modèle sera sauvegardé directement sous /opt/airflow/models/
AIRFLOW_HOME = os.getenv('AIRFLOW_HOME', '/opt/airflow')
MODEL_DIR = os.path.join(AIRFLOW_HOME, 'models') # Répertoire 'models' direct sous AIRFLOW_HOME
os.makedirs(MODEL_DIR, exist_ok=True)

# Nom spécifique du fichier modèle pour RandomForest
MODEL_FILENAME = "flight_delay_random_forest_model.pkl"
MODEL_PATH = os.path.join(MODEL_DIR, MODEL_FILENAME) # Chemin complet vers le fichier modèle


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


def fetch_training_data_from_db():
    """
    Récupère les données d'entraînement du modèle depuis la base de données PostgreSQL.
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
                departure_delay_minutes,
                is_delayed
            FROM
                public.model_training_data
            WHERE
                is_delayed IS NOT NULL
                AND dep_temperature_2m::text != 'NaN'
                AND dep_relative_humidity_2m::text != 'NaN'
                AND dep_dew_point_2m::text != 'NaN'
                AND dep_apparent_temperature::text != 'NaN'
                AND dep_pressure_msl::text != 'NaN'
                AND dep_surface_pressure::text != 'NaN'
                AND departure_delay_minutes::text != 'NaN'
                AND flight_date::date != CURRENT_DATE - INTERVAL '1 day'
            ORDER BY
                flight_date;
            """
            df = pd.read_sql(query, conn)
            print(f"✅ {len(df)} lignes de données récupérées de la base de données.")
            return df
        except Exception as e:
            print(f"❌ Erreur lors de la récupération des données : {e}")
            raise
        finally:
            if conn:
                conn.close()
    else:
        print("❌ Impossible de récupérer les données : connexion à la base de données échouée.")
        raise Exception("Impossible de récupérer les données : connexion à la base de données échouée.")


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


def train_and_save_random_forest_model(): # Nom de la fonction principale mis à jour
    """
    Fonction principale pour charger les données, prétraiter, entraîner le modèle RandomForest
    et le sauvegarder. Cette fonction sera appelée par Airflow.
    """
    print("🚀 Début de l'entraînement du modèle RandomForest de prédiction des retards de vol.")

    df = fetch_training_data_from_db()

    if df.empty:
        print("🛑 Aucune donnée à traiter ou erreur lors de la récupération. Arrêt du processus d'entraînement.")
        return

    df["journey_duration_min"] = df["total_journey_duration"].apply(parse_duration)

    features = [
        "journey_duration_min",
        "dep_temperature_2m", "dep_relative_humidity_2m", "dep_dew_point_2m",
        "dep_apparent_temperature", "dep_pressure_msl", "dep_surface_pressure",
        "dep_precipitation", "dep_rain", "dep_snowfall", "dep_weather_code",
        "dep_cloud_cover", "dep_wind_speed_10m", "dep_wind_direction_10m",
        "dep_wind_gusts_10m",
        "departure_delay_minutes",
        "airline_id", "departure_airport_code", "arrival_airport_code"
    ]

    existing_features = [col for col in features if col in df.columns]
    if len(existing_features) < len(features):
        missing_features = set(features) - set(existing_features)
        print(f"⚠️ Attention : Les features suivantes sont manquantes dans les données : {missing_features}")
    
    if "is_delayed" not in df.columns:
        print("🛑 La colonne 'is_delayed' est manquante. Impossible d'entraîner le modèle.")
        raise ValueError("Colonne 'is_delayed' manquante dans les données.")

    df_filtered = df[existing_features + ["is_delayed"]].copy() 

    numeric_features_for_imputation = [col for col in existing_features if col not in ["airline_id", "departure_airport_code", "arrival_airport_code"]]
    for col in numeric_features_for_imputation:
        if col in df_filtered.columns:
            df_filtered[col] = pd.to_numeric(df_filtered[col], errors='coerce')
            if df_filtered[col].isnull().any():
                mean_val = df_filtered[col].mean()
                df_filtered[col].fillna(mean_val, inplace=True)
                print(f"Imputation des NaN dans '{col}' avec la moyenne : {mean_val:.2f}")

    df_filtered.replace([float('inf'), float('-inf')], pd.NA, inplace=True)
    
    df_filtered.dropna(subset=["journey_duration_min", "is_delayed", "departure_delay_minutes"], inplace=True)

    categorical_cols = ["airline_id", "departure_airport_code", "arrival_airport_code"]
    existing_categorical_cols = [col for col in categorical_cols if col in df_filtered.columns]
    df_encoded = pd.get_dummies(df_filtered, columns=existing_categorical_cols)

    if "is_delayed" not in df_encoded.columns:
        print("🛑 La colonne 'is_delayed' a été perdue pendant l'encodage. Vérifiez le code.")
        raise ValueError("Colonne 'is_delayed' perdue pendant l'encodage.")

    X = df_encoded.drop(columns=["is_delayed"])
    y = df_encoded["is_delayed"]

    if X.empty or y.empty:
        print("🛑 Les données sont vides après le pré-traitement final. Impossible d'entraîner le modèle.")
        return

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)

    print(f"Taille de l'ensemble d'entraînement : {X_train.shape[0]} échantillons")
    print(f"Taille de l'ensemble de test : {X_test.shape[0]} échantillons")
    print(f"Proportion de retards dans y_train : {y_train.mean():.2f}")
    print(f"Proportion de retards dans y_test : {y_test.mean():.2f}")

    print("Entraînement du modèle RandomForestClassifier...")
    model = RandomForestClassifier(n_estimators=100, random_state=42, class_weight='balanced')
    model.fit(X_train, y_train)
    print("✅ Modèle RandomForestClassifier entraîné.")

    print("Évaluation du modèle...")
    y_pred = model.predict(X_test)
    print("\n--- Rapport de Classification ---")
    print(classification_report(y_test, y_pred))

    try:
        y_prob = model.predict_proba(X_test)[:, 1]
        roc_auc = roc_auc_score(y_test, y_prob)
        print(f"Score AUC-ROC : {roc_auc:.4f}")
    except Exception as e:
        print(f"Impossible de calculer l'AUC-ROC (peut-être une seule classe dans y_test ou y_pred) : {e}")

    cm = confusion_matrix(y_test, y_pred)
    print("\n--- Matrice de Confusion ---")
    print(cm)
    print("Matrice de confusion : [[Vrais Négatifs, Faux Positifs], [Faux Négatifs, Vrais Positifs]]")

    try:
        joblib.dump(model, MODEL_PATH)
        print(f"✅ Modèle sauvegardé sous : {MODEL_PATH}")
    except Exception as e:
        print(f"❌ Erreur lors de la sauvegarde du modèle : {e}")
        raise

if __name__ == "__main__":
    train_and_save_random_forest_model() # Appel de la fonction principale
