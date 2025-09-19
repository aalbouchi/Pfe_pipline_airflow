
import psycopg2
import psycopg2.extras
import pandas as pd
from datetime import datetime, timedelta
import pendulum
import os

# === Configuration de la base de données PostgreSQL ===
DB_HOST = "db"
DB_NAME = "flight_data_db"
DB_USER = "user"
DB_PASSWORD = "password"

# Le dictionnaire des fuseaux horaires n'est PAS nécessaire si on joint uniquement par date.
# AIRPORT_TIMEZONES = { ... }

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

def init_model_training_table():
    """
    Initialise la table 'model_training_data' si elle n'existe pas.
    Assurez-vous que les noms de colonnes correspondent aux données que vous allez insérer.
    """
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS model_training_data (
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
            print("✅ Table PostgreSQL `model_training_data` vérifiée/créée.")
        except psycopg2.Error as e:
            print(f"❌ Échec de création/vérification de la table `model_training_data`: {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    else:
        print("❌ Impossible d'initialiser la table finale : connexion échouée.")

def prepare_and_save_model_data(target_date_str):
    """
    Charge les données de vol et météo pour une date donnée, les joint par DATE UNIQUEMENT,
    calcule les retards et sauvegarde le tout dans une table finale pour le modèle.
    """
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
            print(f"⚠️ Aucune donnée de vol trouvée pour la date {target_date_str}. Aucune donnée finale à préparer.")
            return

        # Simplement extraire la date du vol pour la jointure.
        # Convertir en datetime puis en string pour s'assurer du format YYYY-MM-DD
        flights_df['dep_date_str'] = pd.to_datetime(flights_df['scheduled_departure_time_local'], errors='coerce').dt.strftime('%Y-%m-%d')
        flights_df['arr_date_str'] = pd.to_datetime(flights_df['scheduled_arrival_time_local'], errors='coerce').dt.strftime('%Y-%m-%d')

        print("Chargement des données météo...")
        # Nous récupérons toutes les données météo car nous allons les agréger par jour.
        # La colonne 'hour' est chargée mais sera ignorée/agrégée.
        weather_df_raw = pd.read_sql_query("""
            SELECT
                airport_code,
                date,
                hour, -- Cette colonne sera utilisée pour l'agrégation mais pas pour la jointure directe
                temperature_2m, relative_humidity_2m, dew_point_2m,
                apparent_temperature, pressure_msl, surface_pressure,
                precipitation, rain, snowfall, weather_code, cloud_cover,
                wind_speed_10m, wind_direction_10m, wind_gusts_10m
            FROM weather_data;
        """, conn)

        # Assurez-vous que 'date' dans weather_df_raw est un string YYYY-MM-DD
        # (si ce n'est pas déjà le cas et qu'il n'y a pas d'erreur lors de l'ingestion).
        weather_df_raw['date'] = pd.to_datetime(weather_df_raw['date'], errors='coerce').dt.strftime('%Y-%m-%d')
        weather_df_raw.dropna(subset=['date'], inplace=True) # Supprimer les lignes où la conversion de date a échoué

        if weather_df_raw.empty:
            print(f"⚠️ Aucune donnée météo trouvée dans weather_data. Impossible de joindre.")
            return

        print("Agrégation des données météo par jour et par aéroport (moyenne horaire)...")

        # Définir les colonnes à agréger par la moyenne (variables continues)
        avg_features = [
            "temperature_2m", "relative_humidity_2m", "dew_point_2m",
            "apparent_temperature", "pressure_msl", "surface_pressure",
            "precipitation", "rain", "snowfall",
            "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m"
        ]

        # S'assurer que les colonnes numériques sont bien numériques avant l'agrégation
        for col in avg_features + ['weather_code', 'cloud_cover']:
            weather_df_raw[col] = pd.to_numeric(weather_df_raw[col], errors='coerce')


        # Agréger par airport_code et date, en prenant la moyenne de toutes les colonnes numériques.
        weather_df_daily = weather_df_raw.groupby(['airport_code', 'date'])[
            avg_features + ['weather_code', 'cloud_cover']
        ].mean().reset_index()

        # Convertir weather_code et cloud_cover en int après la moyenne (remplir NaN avec 0 ou la valeur par défaut si besoin)
        # Ceci est important car la moyenne peut donner des floats.
        weather_df_daily['weather_code'] = weather_df_daily['weather_code'].fillna(0).astype(int)
        weather_df_daily['cloud_cover'] = weather_df_daily['cloud_cover'].fillna(0).astype(int)


        print("Début de la jointure des données de vol et météo par DATE et aéroport...")

        # Préparer les noms de colonnes pour la jointure de départ
        weather_df_dep_daily = weather_df_daily.copy()
        new_dep_col_names = {col: f"dep_{col}" for col in avg_features + ['weather_code', 'cloud_cover']}
        weather_df_dep_daily.rename(columns=new_dep_col_names, inplace=True)
        weather_df_dep_daily.rename(columns={
            'airport_code': 'departure_airport_code',
            'date': 'dep_date_str' # Jointure sur la date uniquement
        }, inplace=True)

        combined_df = pd.merge(
            flights_df,
            weather_df_dep_daily,
            left_on=['departure_airport_code', 'dep_date_str'],
            right_on=['departure_airport_code', 'dep_date_str'],
            how='left'
        )

        # --- DEBUGGING JOINTURE DEPART ---
        print(f"DEBUG: Nombre de NaN dans 'dep_temperature_2m' après jointure départ (journalière): {combined_df['dep_temperature_2m'].isnull().sum()} / {len(combined_df)}")


        # Préparer les noms de colonnes pour la jointure d'arrivée
        weather_df_arr_daily = weather_df_daily.copy()
        new_arr_col_names = {col: f"arr_{col}" for col in avg_features + ['weather_code', 'cloud_cover']}
        weather_df_arr_daily.rename(columns=new_arr_col_names, inplace=True)
        weather_df_arr_daily.rename(columns={
            'airport_code': 'arrival_airport_code',
            'date': 'arr_date_str' # Jointure sur la date uniquement
        }, inplace=True)

        final_df = pd.merge(
            combined_df,
            weather_df_arr_daily,
            left_on=['arrival_airport_code', 'arr_date_str'],
            right_on=['arrival_airport_code', 'arr_date_str'],
            how='left'
        )

        # --- DEBUGGING JOINTURE ARRIVEE ---
        print(f"DEBUG: Nombre de NaN dans 'arr_temperature_2m' après jointure arrivée (journalière): {final_df['arr_temperature_2m'].isnull().sum()} / {len(final_df)}")


        # Suppression des colonnes intermédiaires utilisées pour la jointure
        final_df.drop(columns=[
            'dep_date_str', 'arr_date_str'
        ], inplace=True, errors='ignore')

        print("Jointure terminée. Calcul de la variable cible 'is_delayed'...")

        final_df['departure_delay_minutes'] = pd.to_numeric(final_df['departure_delay_minutes'], errors='coerce').fillna(0).astype(int)
        final_df['is_delayed'] = (final_df['departure_delay_minutes'] > 15).astype(int)

        columns_to_keep = [
            'flight_id',
            'flight_date',
            'airline_id',
            'flight_number',
            'departure_airport_code',
            'arrival_airport_code',
            'departure_delay_minutes',
            'is_delayed',
            'scheduled_departure_time_local',
            'scheduled_arrival_time_local',
            'scheduled_aircraft_code',
            'total_journey_duration',
            'departure_terminal',
            'arrival_terminal',

            'dep_temperature_2m', 'dep_relative_humidity_2m', 'dep_dew_point_2m',
            'dep_apparent_temperature', 'dep_pressure_msl', 'dep_surface_pressure',
            'dep_precipitation', 'dep_rain', 'dep_snowfall', 'dep_weather_code',
            'dep_cloud_cover',
            'dep_wind_speed_10m', 'dep_wind_direction_10m', 'dep_wind_gusts_10m',

            'arr_temperature_2m', 'arr_relative_humidity_2m', 'arr_dew_point_2m',
            'arr_apparent_temperature', 'arr_pressure_msl', 'arr_surface_pressure',
            'arr_precipitation', 'arr_rain', 'arr_snowfall', 'arr_weather_code',
            'arr_cloud_cover',
            'arr_wind_speed_10m', 'arr_wind_direction_10m', 'arr_wind_gusts_10m',
        ]

        existing_columns_to_keep = [col for col in columns_to_keep if col in final_df.columns]
        missing_columns = [col for col in columns_to_keep if col not in final_df.columns]
        if missing_columns:
            print(f"⚠️ Attention: Les colonnes suivantes sont manquantes dans le DataFrame final et ne seront pas incluses: {missing_columns}")

        final_df_model = final_df[existing_columns_to_keep].copy()

        # weather_code et cloud_cover sont déjà en int après l'agrégation, mais re-vérifions
        int_weather_cols_to_convert = [
            'dep_weather_code', 'arr_weather_code',
            'dep_cloud_cover', 'arr_cloud_cover'
        ]
        for col in int_weather_cols_to_convert:
            if col in final_df_model.columns:
                final_df_model[col] = pd.to_numeric(final_df_model[col], errors='coerce').fillna(0).astype(int)


        final_df_model['record_load_date'] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        print(f"Préparation terminée. {len(final_df_model)} lignes prêtes pour l'insertion dans la table du modèle.")

        # --- DEBUGGING : Afficher les premières lignes du DataFrame final avant insertion ---
        print("\nDEBUG: Aperçu des données du modèle avant insertion:")
        print(final_df_model.head())
        # --- DEBUGGING : Compter les valeurs NaN dans les colonnes météo avant insertion ---
        print("\nDEBUG: Nombre de NaN par colonne météo dans final_df_model:")
        for col in [c for c in final_df_model.columns if 'dep_' in c or 'arr_' in c]:
            print(f"  {col}: {final_df_model[col].isnull().sum()}")


        cursor = conn.cursor()
        try:
            cols = ', '.join(final_df_model.columns)
            placeholders = ', '.join([f'%({col})s' for col in final_df_model.columns])

            update_cols = [f"{col} = EXCLUDED.{col}" for col in final_df_model.columns if col not in ['id', 'flight_id']]
            on_conflict_clause = ""
            if update_cols:
                update_clause = ", ".join(update_cols)
                on_conflict_clause = f"ON CONFLICT (flight_id) DO UPDATE SET {update_clause}"
            else: # Fallback if no updatable columns are found (should not happen with flight_id as unique)
                on_conflict_clause = "ON CONFLICT (flight_id) DO NOTHING"


            insert_query = f"""
                INSERT INTO model_training_data ({cols})
                VALUES ({placeholders})
                {on_conflict_clause}
            """

            records_to_insert = final_df_model.to_dict(orient='records')

            psycopg2.extras.execute_batch(cursor, insert_query, records_to_insert)
            conn.commit()
            print(f"✅ {len(records_to_insert)} enregistrements insérés/mis à jour dans `model_training_data` pour la date {target_date_str}.")

        except psycopg2.Error as e:
            print(f"❌ Échec de l'insertion dans `model_training_data` : {e}")
            conn.rollback()
        finally:
            cursor.close()

    except Exception as e:
        print(f"❌ Erreur lors du processus de préparation des données du modèle : {e}")
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    init_model_training_table()

    # --- Dates à traiter ---
    # Récupérer la date d'exécution d'Airflow si disponible, sinon utiliser la date actuelle UTC
    airflow_execution_date_str = os.getenv('AIRFLOW_EXECUTION_DATE')
    if airflow_execution_date_str:
        execution_dt_utc = pendulum.parse(airflow_execution_date_str)
    else:
        print("ℹ️ Variable d'environnement AIRFLOW_EXECUTION_DATE non trouvée. Utilisation de la date d'aujourd'hui UTC.")
        execution_dt_utc = pendulum.now("UTC")

    # Calcul de la date J-1 par rapport à la date d'exécution
    date_j_minus_1 = execution_dt_utc.subtract(days=1).date()

    # Ne traiter que J-1
    dates_to_process = [
        date_j_minus_1.strftime("%Y-%m-%d")
    ]
    print(f"Dates de données à préparer pour le modèle (J-1 seulement) : {dates_to_process}")


    for date_str in dates_to_process:
        print(f"\n--- Préparation des données pour le modèle pour la date : {date_str} ---")
        prepare_and_save_model_data(date_str)

    print("\n✅ Processus de préparation des données du modèle terminé.")
