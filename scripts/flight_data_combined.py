
import psycopg2
import psycopg2.extras # Pour execute_batch
from datetime import datetime, timedelta

# === Configuration de la base de données PostgreSQL ===
DB_HOST = "db"
DB_NAME = "flight_data_db"
DB_USER = "user"
DB_PASSWORD = "password"

def get_db_connection():
    """
    Établit une connexion à la base de données PostgreSQL.
    """
    conn = None
    try:
        conn = psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        print("✅ Connexion à la base de données PostgreSQL établie.")
        return conn
    except psycopg2.Error as e:
        print(f"❌ Erreur de connexion à la base de données PostgreSQL : {e}")
        return None

def init_combined_table():
    """
    Initialise ou vérifie la table 'flight_data_combined' avec les colonnes nécessaires.
    """
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS flight_data_combined (
                    id SERIAL PRIMARY KEY,
                    flight_date TEXT NOT NULL,
                    airline_id TEXT NOT NULL,
                    flight_number TEXT NOT NULL,
                    departure_airport_code TEXT NOT NULL,
                    arrival_airport_code TEXT NOT NULL,
                    status_code TEXT,
                    status_description TEXT,
                    actual_departure_time_local TEXT,
                    estimated_departure_time_local TEXT,
                    actual_arrival_time_local TEXT,
                    estimated_arrival_time_local TEXT,
                    aircraft_code_status TEXT,
                    total_journey_duration TEXT,
                    scheduled_departure_time_local TEXT,
                    scheduled_arrival_time_local TEXT,
                    scheduled_aircraft_code TEXT,
                    departure_terminal TEXT,
                    arrival_terminal TEXT,
                    departure_delay_minutes NUMERIC,
                    record_load_date TEXT,

                    -- Contrainte d'unicité pour éviter les doublons pour un même vol/jour
                    UNIQUE (flight_date, airline_id, flight_number, departure_airport_code, arrival_airport_code)
                );
            """)
            conn.commit()
            print("✅ Table 'flight_data_combined' vérifiée/créée (avec unicité) dans PostgreSQL.")
        except psycopg2.Error as e:
            print(f"❌ Erreur lors de la création de la table 'flight_data_combined' : {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()
    else:
        print("❌ Impossible d'initialiser la table combinée : connexion échouée.")

def combine_and_insert_flight_data(target_date_str):
    """
    Joint les données de statut et d'horaire pour une date donnée,
    calcule le retard, et insère les données uniques dans flight_data_combined.
    """
    conn = get_db_connection()
    if not conn:
        print("❌ Connexion à la base de données échouée. Impossible de traiter les données.")
        return

    cursor = conn.cursor()

    try:
        # Requête de jointure pour collecter les données
        # ATTENTION : La ligne 'fs.aircraft_code AS aircraft_code_status,' a été changée en 'fs.aircraft_code_status,'
        cursor.execute("""
            SELECT
                fs.flight_date,
                fs.airline_id,
                fs.flight_number,
                fs.departure_airport_code,
                fs.arrival_airport_code,
                fs.status_code,
                fs.status_description,
                fs.actual_departure_time_local,
                fs.estimated_departure_time_local,
                fs.actual_arrival_time_local,
                fs.estimated_arrival_time_local,
                fs.aircraft_code_status, -- CORRIGÉ : Utilise le nom de colonne correct de flight_status
                sch.total_journey_duration,
                sch.scheduled_departure_time_local,
                sch.scheduled_arrival_time_local,
                sch.aircraft_code AS scheduled_aircraft_code,
                sch.departure_terminal,
                sch.arrival_terminal
            FROM
                flight_status AS fs
            INNER JOIN
                flight_schedules AS sch
            ON
                fs.airline_id = sch.airline_id AND
                fs.flight_number = sch.flight_number AND
                fs.departure_airport_code = sch.origin_airport AND
                fs.arrival_airport_code = sch.destination_airport AND
                fs.flight_date = sch.flight_date
            WHERE
                fs.flight_date = %s;
        """, (target_date_str,))

        rows_to_process = cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]

        data_to_insert = []
        current_load_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        for row in rows_to_process:
            flight_data = dict(zip(columns, row))

            # --- CALCUL DU RETARD AU DÉPART ---
            scheduled_dep_str = flight_data.get('scheduled_departure_time_local')
            actual_dep_str = flight_data.get('actual_departure_time_local')

            departure_delay_minutes = None

            if scheduled_dep_str and actual_dep_str and scheduled_dep_str != 'N/A' and actual_dep_str != 'N/A':
                try:
                    scheduled_dt = datetime.strptime(scheduled_dep_str.strip(), "%Y-%m-%dT%H:%M")
                    actual_dt = datetime.strptime(actual_dep_str.strip(), "%Y-%m-%dT%H:%M")

                    delay_seconds = (actual_dt - scheduled_dt).total_seconds()
                    departure_delay_minutes = max(0, round(delay_seconds / 60, 2))

                except ValueError as ve:
                    print(f"⚠️ Erreur de parsing de date/heure pour le vol {flight_data.get('airline_id', '')}{flight_data.get('flight_number', '')} le {flight_data.get('flight_date', '')}: {ve}. Vérifiez le format: '{scheduled_dep_str}' ou '{actual_dep_str}'")
                    departure_delay_minutes = None
                except TypeError as te:
                    print(f"⚠️ Erreur de type lors du parsing de date pour le vol {flight_data.get('airline_id', '')}{flight_data.get('flight_number', '')} le {flight_data.get('flight_date', '')}: {te}")
                    departure_delay_minutes = None

            flight_data['departure_delay_minutes'] = departure_delay_minutes
            flight_data['record_load_date'] = current_load_date

            data_to_insert.append(flight_data)

        if not data_to_insert:
            print(f"ℹ️ Aucune donnée combinée à insérer pour le {target_date_str}.")
            return

        # Construction de la requête INSERT avec ON CONFLICT (UPSERT)
        insert_columns = ", ".join(data_to_insert[0].keys())
        insert_placeholders = ", ".join([f"%({key})s" for key in data_to_insert[0].keys()])

        update_set_clauses = []
        unique_keys = ['flight_date', 'airline_id', 'flight_number', 'departure_airport_code', 'arrival_airport_code']
        for col_name in data_to_insert[0].keys():
            if col_name not in ['id'] + unique_keys:
                update_set_clauses.append(f"{col_name} = EXCLUDED.{col_name}")

        if not update_set_clauses:
            on_conflict_clause = "DO NOTHING"
            print("ℹ️ Aucune colonne à mettre à jour en cas de conflit. Les doublons seront ignorés.")
        else:
            on_conflict_clause = f"""
                ON CONFLICT (flight_date, airline_id, flight_number, departure_airport_code, arrival_airport_code)
                DO UPDATE SET {", ".join(update_set_clauses)}
            """

        insert_query = f"INSERT INTO flight_data_combined ({insert_columns}) VALUES ({insert_placeholders}) {on_conflict_clause};"

        psycopg2.extras.execute_batch(cursor, insert_query, data_to_insert)
        conn.commit()

        print(f"✅ Tentative d'insertion/mise à jour pour {len(data_to_insert)} enregistrements combinés pour le {target_date_str}.")

    except psycopg2.Error as e:
        print(f"❌ Erreur lors de l'insertion des données combinées pour le {target_date_str} : {e}")
        conn.rollback()
    except Exception as e:
        print(f"❌ Une erreur inattendue est survenue pour le {target_date_str} : {e}")
        conn.rollback()
    finally:
        cursor.close()
        conn.close()

if __name__ == "__main__":
    today = datetime.now().date()
    dates_to_process = [
        today - timedelta(days=1), # Hier (J-1)
        today,                     # Aujourd'hui (J)
        today + timedelta(days=1)  # Demain (J+1)
    ]
    dates_to_process = sorted(list(set(dates_to_process)))

    print(f"\n--- Démarrage du job de jointure et d'insertion pour les dates: {dates_to_process} ---")

    init_combined_table()

    for current_date in dates_to_process:
        target_date_str = current_date.strftime("%Y-%m-%d")
        print(f"\n--- Traitement des données combinées pour le {target_date_str} ---")
        combine_and_insert_flight_data(target_date_str)

    print(f"\n--- Fin du job de jointure et d'insertion pour toutes les dates cibles. ---")
