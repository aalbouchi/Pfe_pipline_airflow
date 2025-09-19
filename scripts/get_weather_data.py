
import requests
import psycopg2
import psycopg2.extras
import os
import sys
import pendulum
import time
from datetime import datetime, timedelta

# Assurez-vous que le fichier config.py est dans le même répertoire ou dans un répertoire accessible au PYTHONPATH
from config import airport_coordinates

# === Configuration de la base de données PostgreSQL ===
DB_HOST = "db"
DB_NAME = "flight_data_db"
DB_USER = "user"
DB_PASSWORD = "password"

def get_db_connection():
    """Tente d'établir une connexion à la base de données PostgreSQL."""
    conn = None
    try:
        conn = psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        print("✅ Connexion à la base de données PostgreSQL établie.")
        return conn
    except psycopg2.Error as e:
        print(f"❌ Connexion PostgreSQL échouée : {e}")
        return None

def init_db():
    """
    Initialise la base de données en créant la table 'weather_data' si elle n'existe pas.
    Restaure la contrainte UNIQUE pour éviter les doublons pour (airport_code, date, hour).
    """
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS weather_data (
                    id SERIAL PRIMARY KEY,
                    airport_code TEXT NOT NULL,
                    latitude REAL,
                    longitude REAL,
                    date TEXT NOT NULL,
                    hour INTEGER NOT NULL,
                    temperature_2m REAL,
                    relative_humidity_2m REAL,
                    dew_point_2m REAL,
                    apparent_temperature REAL,
                    pressure_msl REAL,
                    surface_pressure REAL,
                    precipitation REAL,
                    rain REAL,
                    snowfall REAL,
                    weather_code INTEGER,
                    cloud_cover REAL,
                    wind_speed_10m REAL,
                    wind_direction_10m REAL,
                    wind_gusts_10m REAL,
                    record_date TEXT,
                    -- Contrainte d'unicité pour (airport_code, date, hour)
                    UNIQUE (airport_code, date, hour)
                )
            """)
            conn.commit()
            print("✅ Table PostgreSQL `weather_data` vérifiée/créée avec contrainte unique.")
        except psycopg2.Error as e:
            print(f"❌ Échec de création/vérification de la table : {e}")
            conn.rollback()
        finally:
            if cursor:
                cursor.close()
            if conn:
                conn.close()
    else:
        print("❌ Impossible d'initialiser la base de données : connexion échouée.")

# === Configuration de l'API météo historique ===
API_URL = "https://archive-api.open-meteo.com/v1/archive"

def get_historical_weather(latitude, longitude, start_date, end_date):
    """
    Récupère les données météorologiques historiques pour des coordonnées et une période données
    via l'API Open-Meteo.
    """
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "start_date": start_date.strftime("%Y-%m-%d"),
        "end_date": end_date.strftime("%Y-%m-%d"),
        "hourly": ",".join([
            "temperature_2m", "relative_humidity_2m", "dew_point_2m",
            "apparent_temperature", "pressure_msl", "surface_pressure",
            "precipitation", "rain", "snowfall", "weather_code", "cloud_cover",
            "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m"
        ])
    }
    try:
        response = requests.get(API_URL, params=params)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur lors de l'appel à l'API météo (URL: {response.url if 'response' in locals() else 'N/A'}, Params: {params}) : {e}")
        return None

def parse_and_save_weather_data(weather_json, airport_code, latitude, longitude):
    """
    Analyse les données JSON de l'API météo et les insère/met à jour dans la table 'weather_data' de PostgreSQL.
    Utilise ON CONFLICT DO UPDATE SET pour rafraîchir les enregistrements existants.
    """
    if not weather_json or "hourly" not in weather_json:
        print(f"❌ Données météo absentes ou format inattendu pour l'aéroport : {airport_code}.")
        return

    hourly = weather_json["hourly"]
    times = hourly.get("time", [])

    meteo_cols = [
        "temperature_2m", "relative_humidity_2m", "dew_point_2m",
        "apparent_temperature", "pressure_msl", "surface_pressure",
        "precipitation", "rain", "snowfall", "weather_code", "cloud_cover",
        "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m"
    ]

    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            records_to_insert = []
            for i, timestamp in enumerate(times):
                record = {
                    "airport_code": airport_code,
                    "latitude": latitude,
                    "longitude": longitude,
                    "date": timestamp[:10],
                    "hour": int(timestamp[11:13]),
                    "record_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                }

                empty = True
                for col in meteo_cols:
                    val = hourly.get(col, [None] * len(times))[i]
                    record[col] = val
                    if val is not None:
                        empty = False

                # On n'ignore plus les enregistrements 'empty' car ils pourraient être mis à jour plus tard.
                # Cependant, si *toutes* les valeurs pour toutes les heures du jour sont None,
                # cela indique un problème avec l'API ou des données non disponibles.
                # Pour cette logique d'UPSERT, nous voulons insérer/mettre à jour même avec des NULLs
                # pour les rafraîchir plus tard.
                # if empty:
                #    continue

                records_to_insert.append(record)

            if not records_to_insert:
                print(f"ℹ️ Aucune donnée météo valide à insérer pour l'aéroport {airport_code}.")
                return

            first_record = records_to_insert[0]
            cols = ', '.join(first_record.keys())
            placeholders = ', '.join([f'%({k})s' for k in first_record.keys()])

            # Définir les colonnes à mettre à jour en cas de conflit
            # Exclure les clés primaires/uniques qui définissent le conflit (airport_code, date, hour)
            update_cols = [
                "latitude", "longitude", "temperature_2m", "relative_humidity_2m",
                "dew_point_2m", "apparent_temperature", "pressure_msl", "surface_pressure",
                "precipitation", "rain", "snowfall", "weather_code", "cloud_cover",
                "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m", "record_date"
            ]
            update_set_clause = ', '.join([f"{col} = EXCLUDED.{col}" for col in update_cols])

            insert_query = f"""
                INSERT INTO weather_data ({cols})
                VALUES ({placeholders})
                ON CONFLICT (airport_code, date, hour) DO UPDATE SET
                    {update_set_clause}
            """

            psycopg2.extras.execute_batch(cursor, insert_query, records_to_insert)

            conn.commit()

            print(f"✅ Tentative d'insertion/mise à jour de {len(records_to_insert)} enregistrements météo pour {airport_code}. Les doublons existants ont été mis à jour.")

        except psycopg2.Error as e:
            print(f"❌ Échec de l'insertion/mise à jour pour l'aéroport {airport_code} : {e}")
            conn.rollback()
        except Exception as e:
            print(f"❌ Erreur générale lors du traitement des données météo pour l'aéroport {airport_code} : {e}")
            conn.rollback()
        finally:
            if cursor:
                cursor.close()
            if conn:
                conn.close()
    else:
        print("❌ Connexion à la base de données impossible pour la sauvegarde des données météorologiques.")


if __name__ == "__main__":
    # Très important : Si vous avez supprimé la contrainte UNIQUE précédemment,
    # vous DEVEZ supprimer la table 'weather_data' de votre base de données
    # AVANT de relancer ce script pour que init_db() recrée la table avec la contrainte.
    # Commande SQL : DROP TABLE IF EXISTS weather_data;
    init_db()

    execution_date_from_airflow = os.getenv('AIRFLOW_EXECUTION_DATE')

    start_date_to_collect_dt = None
    if execution_date_from_airflow:
        execution_dt_obj = pendulum.parse(execution_date_from_airflow)
        # La date de début de collecte sera J-1 par rapport à l'exécution du DAG
        start_date_to_collect_dt = execution_dt_obj.subtract(days=1).date()
    else:
        print("ℹ️ Variable d'environnement AIRFLOW_EXECUTION_DATE non trouvée. Utilisation de la date d'hier UTC comme début.")
        start_date_to_collect_dt = pendulum.now("UTC").subtract(days=1).date()

    # Définir la plage de dates à collecter : J-1, J, J+1
    dates_to_collect = [
        start_date_to_collect_dt, # J-1
        start_date_to_collect_dt + timedelta(days=1), # J
        start_date_to_collect_dt + timedelta(days=2)  # J+1
    ]
    # S'assurer que les dates sont uniques et triées
    dates_to_collect = sorted(list(set(dates_to_collect)))

    print(f"Les dates de collecte météo déterminées sont : {[d.strftime('%Y-%m-%d') for d in dates_to_collect]} (J-1, J, J+1 par rapport à l'exécution du DAG)")

    # Utilisation de tous les aéroports définis dans config.py
    valid_airport_codes = [code for code in airport_coordinates.keys()]

    if not valid_airport_codes:
        print("❌ Aucun aéroport trouvé dans config.py. Veuillez vérifier le fichier.")
        sys.exit(1)

    print(f"\n--- Début de la récupération des données météorologiques pour les dates cibles ---")
    print(f"Aéroports à traiter : {', '.join(valid_airport_codes)}")

    for current_date_dt in dates_to_collect:
        current_date_str = current_date_dt.strftime("%Y-%m-%d")
        print(f"\n--- Traitement des données météorologiques pour le {current_date_str} ---")
        for code in valid_airport_codes:
            coords = airport_coordinates.get(code)
            if not coords:
                print(f"⚠️ Coordonnées absentes pour l'aéroport {code}. Vérifiez config.py.")
                continue

            print(f"➡️ Récupération météo : {code} pour le {current_date_str}")
            # L'API Open-Meteo accepte une plage, mais pour des données horaires précises,
            # il est souvent plus simple de demander jour par jour.
            meteo = get_historical_weather(coords["latitude"], coords["longitude"], current_date_dt, current_date_dt)

            if meteo:
                parse_and_save_weather_data(meteo, code, coords["latitude"], coords["longitude"])
            else:
                print(f"❌ Météo non disponible pour l'aéroport {code} à la date {current_date_str}.")

            time.sleep(0.2) # Pour éviter de surcharger l'API

    print("\n✅ Fin de la collecte des données météorologiques.")
