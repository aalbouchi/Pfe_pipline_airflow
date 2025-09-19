
import psycopg2
import pandas as pd
import pendulum
import sys
from sqlalchemy import create_engine
# from config import airport_coordinates # Plus directement utilisée pour la jointure météo, mais peut rester pour info ou autre usage futur

# === Configuration de la base de données PostgreSQL ===
DB_HOST = "db"
DB_NAME = "flight_data_db"
DB_USER = "user"
DB_PASSWORD = "password"

def get_sqlalchemy_engine():
    """Établit une engine SQLAlchemy pour PostgreSQL."""
    try:
        engine_url = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:5432/{DB_NAME}"
        engine = create_engine(engine_url)
        print("Engine SQLAlchemy créée avec succès.")
        return engine
    except Exception as e:
        print(f"❌ Erreur lors de la création de l'engine SQLAlchemy : {e}")
        return None

def prepare_flight_data(execution_date_str=None):
    """
    Récupère, joint et prépare les données de vol et météorologiques pour une date spécifique (J-1),
    en filtrant les colonnes pour l'entraînement d'un modèle de prédiction de retard.
    """
    engine = get_sqlalchemy_engine()
    if not engine:
        print("Impossible de créer l'engine SQLAlchemy. Abandon de la préparation des données.")
        return

    try:
        # Determine the processing date (J-1)
        if execution_date_str:
            # Airflow passes execution_date (e.g., '2025-06-29').
            # We want to process data for the day *before* this execution date (J-1).
            execution_date = pendulum.parse(execution_date_str)
            process_date = execution_date.subtract(days=1).to_date_string()
        else:
            # Default to yesterday if not run by Airflow or if param is missing
            process_date = pendulum.now("UTC").subtract(days=1).to_date_string()

        print(f"Préparation des données pour la date : {process_date} (J-1 par rapport à l'exécution Airflow)...")

        # --- Récupération des données ---

        # 1. Récupérer les données de flight_schedules pour la date spécifique
        print(f"Récupération et nettoyage des données flight_schedules pour {process_date}...")
        query_schedules = f"""
            SELECT *
            FROM flight_schedules
            WHERE flight_date = '{process_date}'
        """
        df_schedules_raw = pd.read_sql(query_schedules, engine)

        df_schedules = df_schedules_raw.sort_values(by='record_date', ascending=False) \
                                      .drop_duplicates(subset=[
                                          "airline_id", "flight_number", "flight_date",
                                          "origin_airport", "destination_airport"
                                      ], keep='first')
        print(f"  {len(df_schedules_raw)} enregistrements d'horaires bruts récupérés.")
        print(f"  {len(df_schedules)} enregistrements d'horaires uniques conservés après déduplication.")


        # 2. Récupérer les données de flight_status pour la date spécifique
        print(f"Récupération et nettoyage des données flight_status pour {process_date}...")
        query_status = f"""
            SELECT *
            FROM flight_status
            WHERE flight_date = '{process_date}'
        """
        df_status_raw = pd.read_sql(query_status, engine)

        df_status = df_status_raw.sort_values(by='record_date', ascending=False) \
                                 .drop_duplicates(subset=[
                                     "airline_id", "flight_number", "flight_date",
                                     "departure_airport_code", "arrival_airport_code"
                                 ], keep='first')
        print(f"  {len(df_status_raw)} enregistrements de statut bruts récupérés.")
        print(f"  {len(df_status)} enregistrements de statut uniques conservés après déduplication.")


        # 3. Récupérer les données de weather_data pour la date spécifique
        print(f"Récupération des données météorologiques pour {process_date}...")
        # La colonne 'airport_code' est déjà présente dans weather_data
        query_weather = f"SELECT * FROM weather_data WHERE date = '{process_date}'"
        df_weather = pd.read_sql(query_weather, engine)
        print(f"  {len(df_weather)} enregistrements météo récupérés.")

        # --- Préparation des données météo pour une jointure quotidienne (agrégation par jour) ---
        # Renommer la colonne 'date' en 'weather_date' pour éviter les conflits de nom de colonne lors des jointures finales
        df_weather_cleaned = df_weather.rename(columns={"date": "weather_date"})

        weather_numeric_cols = [
            'temperature_2m', 'relative_humidity_2m', 'dew_point_2m',
            'apparent_temperature', 'pressure_msl', 'surface_pressure',
            'precipitation', 'rain', 'snowfall', 'weather_code', 'cloud_cover', # 'weather_code' est aussi numérique
            'wind_speed_10m', 'wind_direction_10m', 'wind_gusts_10m'
        ]

        # Convertir les colonnes météo en numérique (si elles ne le sont pas déjà)
        for col in weather_numeric_cols:
            df_weather_cleaned[col] = pd.to_numeric(df_weather_cleaned[col], errors='coerce')

        # Agrégation : prendre la moyenne des valeurs numériques par aéroport et par jour
        # Utiliser 'airport_code' et 'weather_date' comme clés de regroupement
        df_weather_aggregated = df_weather_cleaned.groupby(['airport_code', 'weather_date']).agg({
            col: 'mean' for col in weather_numeric_cols # Moyenne pour les colonnes numériques
        }).reset_index()
        print(f"  Météo agrégée par jour/aéroport: {len(df_weather_aggregated)} enregistrements.")


        # --- Conversion des colonnes de temps et Feature Engineering de base ---
        time_cols_schedules = [
            "scheduled_departure_time_local",
            "scheduled_arrival_time_local",
        ]
        for col in time_cols_schedules:
            df_schedules[col] = pd.to_datetime(df_schedules[col], format='%Y-%m-%dT%H:%M', errors="coerce")

        time_cols_status = [
            "actual_departure_time_local",
            "estimated_departure_time_local",
            "actual_arrival_time_local",
            "estimated_arrival_time_local",
        ]
        for col in time_cols_status:
            df_status[col] = pd.to_datetime(df_status[col], format='%Y-%m-%dT%H:%M', errors="coerce")

        # --- Jointure des données (principale) ---
        print("Jointure des tables status et schedules...")
        # Utilise les colonnes de jointure robustes
        df_merged = pd.merge(
            df_status,
            df_schedules,
            left_on=["airline_id", "flight_number", "flight_date", "departure_airport_code", "arrival_airport_code"],
            right_on=["airline_id", "flight_number", "flight_date", "origin_airport", "destination_airport"],
            how="left",
            suffixes=("_status", "_schedule"),
        )
        print(f"  Après jointure status-schedules : {len(df_merged)} enregistrements.")

        # Jointure avec les données météo (départ) - AGRÉGÉE PAR JOUR
        print("Jointure avec les données météo de départ (agrégées)...")
        # Prépare les colonnes météo pour la jointure de départ
        rename_map_dep = {col: f"{col}_dep_weather" for col in df_weather_aggregated.columns if col not in ['airport_code', 'weather_date']}
        df_merged = pd.merge(
            df_merged,
            df_weather_aggregated.rename(columns=rename_map_dep),
            left_on=["departure_airport_code", "flight_date"], # Jointure sur le code aéroport et la date du vol
            right_on=["airport_code", "weather_date"],
            how="left",
        )
        # Supprime les colonnes de jointure temporaires pour cette jointure spécifique
        df_merged = df_merged.drop(columns=['airport_code', 'weather_date'], errors='ignore')
        print(f"  Après jointure avec météo départ (agrégée) : {len(df_merged)} enregistrements.")


        # Jointure avec les données météo (arrivée) - AGRÉGÉE PAR JOUR
        print("Jointure avec les données météo d'arrivée (agrégées)...")
        # Prépare les colonnes météo pour la jointure d'arrivée
        rename_map_arr = {col: f"{col}_arr_weather" for col in df_weather_aggregated.columns if col not in ['airport_code', 'weather_date']}
        df_merged = pd.merge(
            df_merged,
            df_weather_aggregated.rename(columns=rename_map_arr),
            left_on=["arrival_airport_code", "flight_date"], # Jointure sur le code aéroport et la date du vol
            right_on=["airport_code", "weather_date"],
            how="left",
        )
        # Supprime les colonnes de jointure temporaires pour cette jointure spécifique
        df_merged = df_merged.drop(columns=['airport_code', 'weather_date'], errors='ignore')
        print(f"  Après jointure avec météo arrivée (agrégée) : {len(df_merged)} enregistrements.")


        # --- Ingénierie de Fonctionnalités supplémentaires et Nettoyage Final ---
        print("Nettoyage et ingénierie de fonctionnalités finales...")

        # Calcul du délai de départ (minutes)
        df_merged["departure_delay_minutes"] = (
            df_merged["actual_departure_time_local"] - df_merged["scheduled_departure_time_local"]
        ).dt.total_seconds() / 60
        # Cible de prédiction: 1 si délai > 15 minutes, 0 sinon
        df_merged["is_delayed"] = (df_merged["departure_delay_minutes"] > 15).astype(int)
        # Gérer les NaN pour departure_delay_minutes si 'actual_departure_time_local' est manquant
        df_merged["departure_delay_minutes"] = df_merged["departure_delay_minutes"].fillna(0)

        # Ingénierie de fonctionnalités temporelles
        # Vérifie si la colonne est déjà de type datetime avant d'essayer d'extraire
        if pd.api.types.is_datetime64_any_dtype(df_merged['scheduled_departure_time_local']):
            df_merged['scheduled_departure_hour'] = df_merged['scheduled_departure_time_local'].dt.hour
            df_merged['scheduled_departure_minute'] = df_merged['scheduled_departure_time_local'].dt.minute
        else: # Fallback si la conversion précédente a échoué pour une raison X
            df_merged['scheduled_departure_hour'] = None
            df_merged['scheduled_departure_minute'] = None

        df_merged['day_of_week'] = pd.to_datetime(df_merged['flight_date']).dt.dayofweek # Lundi=0, Dimanche=6
        df_merged['month'] = pd.to_datetime(df_merged['flight_date']).dt.month

        # Conversion de 'total_journey_duration' en minutes
        def parse_duration_to_minutes(duration_str):
            if pd.isna(duration_str) or not isinstance(duration_str, str):
                return None
            total_minutes = 0
            duration_part = duration_str.split('T')[-1] # Prend la partie après 'T' ou la chaîne entière

            if 'H' in duration_part:
                hours_part = duration_part.split('H')[0]
                if hours_part:
                    try:
                        total_minutes += int(hours_part) * 60
                    except ValueError:
                        pass
                duration_part = duration_part.split('H', 1)[1]

            if 'M' in duration_part:
                minutes_part = duration_part.split('M')[0]
                if minutes_part:
                    try:
                        total_minutes += int(minutes_part)
                    except ValueError:
                        pass
            return total_minutes

        df_merged['scheduled_duration_minutes'] = df_merged['total_journey_duration'].apply(parse_duration_to_minutes)
        df_merged = df_merged.drop(columns=['total_journey_duration'], errors='ignore')

        # Gérer les valeurs 'N/A' dans aircraft_code_status
        # On peut décider de les laisser en tant que string ou de les remplacer par None/NaN
        # Ici, on les convertit en None pour les laisser comme objets si on n'a pas besoin de les typer spécifiquement pour le moment.
        # Plus tard, lors de l'encodage, ces 'N/A' seront traités comme une catégorie à part entière.
        df_merged['aircraft_code_status'] = df_merged['aircraft_code_status'].replace('N/A', None)


        # --- Sélection finale des colonnes pour le modèle ---
        # Définir la liste des colonnes que nous voulons conserver pour le modèle
        features_to_keep = [
            # Identifiants et caractéristiques du vol
            "airline_id",
            "flight_number",
            "flight_date", # Peut être utile pour l'analyse temporelle ou des features futures
            "departure_airport_code",
            "arrival_airport_code",
            "scheduled_duration_minutes",
            "aircraft_code_status", # Ajouté ici car présent dans tes données d'exemple

            # Caractéristiques temporelles dérivées
            "scheduled_departure_hour",
            "scheduled_departure_minute",
            "day_of_week",
            "month",

            # Caractéristiques météorologiques (Départ)
            'temperature_2m_dep_weather', 'relative_humidity_2m_dep_weather', 'dew_point_2m_dep_weather',
            'apparent_temperature_dep_weather', 'pressure_msl_dep_weather', 'surface_pressure_dep_weather',
            'precipitation_dep_weather', 'rain_dep_weather', 'snowfall_dep_weather', 'weather_code_dep_weather',
            'cloud_cover_dep_weather', 'wind_speed_10m_dep_weather', 'wind_direction_10m_dep_weather', 'wind_gusts_10m_dep_weather',

            # Caractéristiques météorologiques (Arrivée)
            'temperature_2m_arr_weather', 'relative_humidity_2m_arr_weather', 'dew_point_2m_arr_weather',
            'apparent_temperature_arr_weather', 'pressure_msl_arr_weather', 'surface_pressure_arr_weather',
            'precipitation_arr_weather', 'rain_arr_weather', 'snowfall_arr_weather', 'weather_code_arr_weather',
            'cloud_cover_arr_weather', 'wind_speed_10m_arr_weather', 'wind_direction_10m_arr_weather', 'wind_gusts_10m_arr_weather',

            # Cible de prédiction
            "is_delayed"
        ]

        # Filtrer les colonnes du DataFrame pour ne garder que celles qui existent et sont dans notre liste
        # C'est une étape cruciale pour la robustesse
        final_columns = [col for col in features_to_keep if col in df_merged.columns]
        df_prepared = df_merged[final_columns].copy() # Utilisation de .copy() pour éviter les SettingWithCopyWarning

        # S'assurer que la colonne cible est bien la dernière
        target_column = 'is_delayed'
        if target_column in df_prepared.columns:
            cols_except_target = [col for col in df_prepared.columns if col != target_column]
            df_prepared = df_prepared[cols_except_target + [target_column]]


        # Vérifier si df_prepared n'est pas vide avant de sauvegarder
        if not df_prepared.empty:
            # Sauvegarder les données préparées dans une nouvelle table PostgreSQL
            print("Sauvegarde des données préparées dans la table prepared_flight_data...")
            # Utilisez df_prepared au lieu de df_merged
            # Ici, 'if_exists="append"' est correct, mais assurez-vous que la table existe AVEC le bon schéma.
            # Pour un premier run propre, DROP TABLE IF EXISTS est recommandé.
            df_prepared.to_sql("prepared_flight_data", engine, if_exists="append", index=False)
            print(f"✅ {len(df_prepared)} enregistrements préparés et sauvegardés dans prepared_flight_data.")
        else:
            print("⚠️ Le DataFrame préparé est vide pour la date. Aucune donnée préparée à sauvegarder.")

    except Exception as e:
        print(f"❌ Erreur lors de la préparation des données : {e}")
    finally:
        # L'engine est gérée par SQLAlchemy, pas besoin de close() manuellement ici.
        pass


if __name__ == "__main__":
    execution_date_from_airflow = None
    if "--execution-date" in sys.argv:
        try:
            index = sys.argv.index("--execution-date")
            execution_date_from_airflow = sys.argv[index + 1]
        except (ValueError, IndexError):
            print("Erreur: --execution-date spécifié sans valeur ou format incorrect. Utilisation de la date par défaut.")

    prepare_flight_data(execution_date_str=execution_date_from_airflow)
