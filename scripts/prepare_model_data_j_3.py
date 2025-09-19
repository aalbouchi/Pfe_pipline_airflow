
import psycopg2
import psycopg2.extras
import pandas as pd
from datetime import datetime
import pendulum
import os

DB_HOST = "db"
DB_NAME = "flight_data_db"
DB_USER = "user"
DB_PASSWORD = "password"

def get_db_connection():
    try:
        conn = psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        print("✅ Connexion à la base de données PostgreSQL établie.")
        return conn
    except psycopg2.Error as e:
        print(f"❌ Connexion PostgreSQL échouée : {e}")
        return None

def init_model_training_table():
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS model_training_data_j_3 (
                    id SERIAL PRIMARY KEY,
                    flight_id INTEGER NOT NULL UNIQUE,
                    flight_date TEXT NOT NULL,
                    airline_id TEXT,
                    flight_number TEXT,
                    departure_airport_code TEXT,
                    arrival_airport_code TEXT,
                    departure_delay_minutes INTEGER,
                    is_delayed INTEGER,
                    scheduled_departure_time_local TEXT,
                    scheduled_arrival_time_local TEXT,
                    scheduled_aircraft_code TEXT,
                    total_journey_duration TEXT,
                    departure_terminal TEXT,
                    arrival_terminal TEXT,
                    dep_temperature_2m REAL,
                    dep_relative_humidity_2m REAL,
                    dep_dew_point_2m REAL,
                    dep_apparent_temperature REAL,
                    dep_pressure_msl REAL,
                    dep_surface_pressure REAL,
                    dep_precipitation REAL,
                    dep_rain REAL,
                    dep_snowfall REAL,
                    dep_weather_code INTEGER,
                    dep_cloud_cover INTEGER,
                    dep_wind_speed_10m REAL,
                    dep_wind_direction_10m REAL,
                    dep_wind_gusts_10m REAL,
                    arr_temperature_2m REAL,
                    arr_relative_humidity_2m REAL,
                    arr_dew_point_2m REAL,
                    arr_apparent_temperature REAL,
                    arr_pressure_msl REAL,
                    arr_surface_pressure REAL,
                    arr_precipitation REAL,
                    arr_rain REAL,
                    arr_snowfall REAL,
                    arr_weather_code INTEGER,
                    arr_cloud_cover INTEGER,
                    arr_wind_speed_10m REAL,
                    arr_wind_direction_10m REAL,
                    arr_wind_gusts_10m REAL,
                    record_load_date TEXT
                );
            """)
            conn.commit()
            print("✅ Table PostgreSQL `model_training_data_j_3` vérifiée/créée.")
        except psycopg2.Error as e:
            print(f"❌ Échec de création/vérification de la table : {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    else:
        print("❌ Impossible d'initialiser la table finale : connexion échouée.")

def prepare_and_save_model_data(target_date_str):
    conn = get_db_connection()
    if not conn:
        return

    try:
        print(f"Chargement des données de vol pour la date : {target_date_str}")
        flights_df = pd.read_sql_query(f"""
            SELECT
                id AS flight_id,
                flight_date,
                airline_id,
                flight_number,
                departure_airport_code,
                arrival_airport_code,
                status_code,
                status_description,
                actual_departure_time_local,
                estimated_departure_time_local,
                actual_arrival_time_local,
                estimated_arrival_time_local,
                aircraft_code_status,
                total_journey_duration,
                scheduled_departure_time_local,
                scheduled_arrival_time_local,
                scheduled_aircraft_code,
                departure_terminal,
                arrival_terminal,
                departure_delay_minutes
            FROM flight_data_combined
            WHERE flight_date = '{target_date_str}';
        """, conn)

        if flights_df.empty:
            print(f"⚠️ Aucune donnée de vol trouvée pour la date {target_date_str}.")
            return

        # Arrondir les heures à l'entier inférieur
        flights_df['dep_datetime'] = pd.to_datetime(flights_df['scheduled_departure_time_local'], errors='coerce')
        flights_df['arr_datetime'] = pd.to_datetime(flights_df['scheduled_arrival_time_local'], errors='coerce')

        flights_df['dep_date'] = flights_df['dep_datetime'].dt.strftime('%Y-%m-%d')
        flights_df['dep_hour'] = flights_df['dep_datetime'].dt.hour

        flights_df['arr_date'] = flights_df['arr_datetime'].dt.strftime('%Y-%m-%d')
        flights_df['arr_hour'] = flights_df['arr_datetime'].dt.hour

        print("Heures de départ (vols):", flights_df['dep_hour'].unique())

        print("Chargement des données météo horaires...")
        weather_df = pd.read_sql_query("""
            SELECT
                airport_code,
                date,
                hour,
                temperature_2m, relative_humidity_2m, dew_point_2m,
                apparent_temperature, pressure_msl, surface_pressure,
                precipitation, rain, snowfall, weather_code, cloud_cover,
                wind_speed_10m, wind_direction_10m, wind_gusts_10m
            FROM weather_data_j_3;
        """, conn)

        weather_df['date'] = pd.to_datetime(weather_df['date'], errors='coerce').dt.strftime('%Y-%m-%d')
        weather_df['hour'] = pd.to_numeric(weather_df['hour'], errors='coerce').astype('Int64')

        print("Heures de météo:", weather_df['hour'].unique())

        # Colonnes météo float
        meteo_float_cols = [
            "temperature_2m", "relative_humidity_2m", "dew_point_2m",
            "apparent_temperature", "pressure_msl", "surface_pressure",
            "precipitation", "rain", "snowfall",
            "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m"
        ]
        # Colonnes météo int
        meteo_int_cols = ["weather_code", "cloud_cover"]

        for col in meteo_float_cols:
            weather_df[col] = pd.to_numeric(weather_df[col], errors='coerce')
        for col in meteo_int_cols:
            weather_df[col] = pd.to_numeric(weather_df[col], errors='coerce').fillna(0).astype(int)
            # Par sécurité, on limite à une plage raisonnable
            weather_df[col] = weather_df[col].clip(lower=0, upper=10000)

        # Jointure météo départ
        weather_dep = weather_df.rename(columns={col: f"dep_{col}" for col in meteo_float_cols + meteo_int_cols})
        weather_dep = weather_dep.rename(columns={
            "airport_code": "departure_airport_code",
            "date": "dep_date",
            "hour": "dep_hour"
        })

        # Jointure météo arrivée
        weather_arr = weather_df.rename(columns={col: f"arr_{col}" for col in meteo_float_cols + meteo_int_cols})
        weather_arr = weather_arr.rename(columns={
            "airport_code": "arrival_airport_code",
            "date": "arr_date",
            "hour": "arr_hour"
        })

        # Jointure sur (aéroport, date, heure)
        df = pd.merge(flights_df, weather_dep, on=['departure_airport_code', 'dep_date', 'dep_hour'], how='left')
        df = pd.merge(df, weather_arr, on=['arrival_airport_code', 'arr_date', 'arr_hour'], how='left')

        print(f"Après jointure, {len(df)} lignes dans le DataFrame.")

        # Variable cible
        df['departure_delay_minutes'] = pd.to_numeric(df['departure_delay_minutes'], errors='coerce').fillna(0).astype(int)
        df['is_delayed'] = (df['departure_delay_minutes'] > 15).astype(int)

        # Colonnes à garder
        columns_to_keep = [
            'flight_id', 'flight_date', 'airline_id', 'flight_number',
            'departure_airport_code', 'arrival_airport_code',
            'departure_delay_minutes', 'is_delayed',
            'scheduled_departure_time_local', 'scheduled_arrival_time_local',
            'scheduled_aircraft_code', 'total_journey_duration',
            'departure_terminal', 'arrival_terminal'
        ] + [f"dep_{col}" for col in meteo_float_cols + meteo_int_cols] + [f"arr_{col}" for col in meteo_float_cols + meteo_int_cols]

        df_final = df[columns_to_keep].copy()
        df_final['record_load_date'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # Sécurité : cast et clip des colonnes int météo
        for col in ['dep_weather_code', 'dep_cloud_cover', 'arr_weather_code', 'arr_cloud_cover']:
            if col in df_final.columns:
                df_final[col] = pd.to_numeric(df_final[col], errors='coerce').fillna(0).astype(int)
                df_final[col] = df_final[col].clip(lower=0, upper=10000)

        # Vérification des valeurs max/min pour les colonnes à risque
        print("\nVérification des valeurs max/min pour les colonnes INTEGER :")
        for col in ['dep_weather_code', 'dep_cloud_cover', 'arr_weather_code', 'arr_cloud_cover', 'departure_delay_minutes', 'is_delayed']:
            if col in df_final.columns:
                print(f"{col}: min={df_final[col].min()}, max={df_final[col].max()}, dtype={df_final[col].dtype}")

        # Vérification des types
        print("\nTypes des colonnes du DataFrame final :")
        print(df_final.dtypes)

        print(f"\nPréparation terminée. {len(df_final)} lignes prêtes pour l'insertion dans la table du modèle.")

        if df_final.empty:
            print("⚠️ Aucun enregistrement à insérer. Vérifiez la concordance des heures et des aéroports.")
            return

        # Insertion dans la table finale
        cursor = conn.cursor()
        cols = ', '.join(df_final.columns)
        placeholders = ', '.join([f'%({col})s' for col in df_final.columns])
        update_cols = [f"{col} = EXCLUDED.{col}" for col in df_final.columns if col not in ['id', 'flight_id']]
        on_conflict_clause = f"ON CONFLICT (flight_id) DO UPDATE SET {', '.join(update_cols)}"

        insert_query = f"""
            INSERT INTO model_training_data_j_3 ({cols})
            VALUES ({placeholders})
            {on_conflict_clause}
        """

        records_to_insert = df_final.to_dict(orient='records')
        psycopg2.extras.execute_batch(cursor, insert_query, records_to_insert)
        conn.commit()
        print(f"✅ {len(records_to_insert)} enregistrements insérés/mis à jour dans `model_training_data_j_3` pour la date {target_date_str}.")

    except Exception as e:
        print(f"❌ Erreur lors du processus de préparation des données du modèle : {e}")
        if conn:
            conn.rollback()
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    init_model_training_table()

    airflow_execution_date_str = os.getenv('AIRFLOW_EXECUTION_DATE')
    if airflow_execution_date_str:
        execution_dt_utc = pendulum.parse(airflow_execution_date_str)
    else:
        print("ℹ️ Variable d'environnement AIRFLOW_EXECUTION_DATE non trouvée. Utilisation de la date d'aujourd'hui UTC.")
        execution_dt_utc = pendulum.now("UTC")

    date_j_minus_3 = execution_dt_utc.subtract(days=3).date()
    dates_to_process = [date_j_minus_3.strftime("%Y-%m-%d")]
    print(f"Dates de données à préparer pour le modèle (J-3 seulement) : {dates_to_process}")

    for date_str in dates_to_process:
        print(f"\n--- Préparation des données pour le modèle pour la date : {date_str} ---")
        prepare_and_save_model_data(date_str)

    print("\n✅ Processus de préparation des données du modèle terminé.")

