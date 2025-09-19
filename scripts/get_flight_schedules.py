
import requests
import json
import psycopg2
import os
import time
from datetime import datetime, timedelta
import sys

# === Lufthansa API Credentials ===
# Remplacez ces valeurs par vos vrais identifiants !
CLIENT_ID = "69sqsa2v76puspgjr894mp8tg"
CLIENT_SECRET = "RG4nwjr4Ry"
TOKEN_URL = "https://api.lufthansa.com/v1/oauth/token"
BASE_URL = "https://api.lufthansa.com/v1"
SCHEDULES_API_URL = f"{BASE_URL}/operations/schedules"

# === Configuration de la base de données PostgreSQL ===
DB_HOST = "db"
DB_NAME = "flight_data_db"
DB_USER = "user"
DB_PASSWORD = "password"

def get_db_connection():
    """
    Tente d'établir une connexion à la base de données PostgreSQL.
    Retourne l'objet de connexion ou None en cas d'erreur.
    """
    conn = None
    try:
        conn = psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        return conn
    except psycopg2.Error as e:
        print(f"❌ Erreur de connexion à la base de données PostgreSQL : {e}")
        return None

def create_backup_table_schedules():
    """
    Crée une table de sauvegarde de flight_schedules avec un horodatage.
    Cette fonction est destinée à une utilisation ponctuelle lors de migrations
    ou avant une opération de nettoyage majeure.
    """
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            backup_table_name = f"flight_schedules_backup_{timestamp}"

            print(f"Tentative de création de la table de sauvegarde : {backup_table_name}...")

            cursor.execute(f"CREATE TABLE IF NOT EXISTS {backup_table_name} AS SELECT * FROM flight_schedules;")
            conn.commit()
            print(f"✅ Table de sauvegarde '{backup_table_name}' créée avec succès.")
            return backup_table_name
        except psycopg2.Error as e:
            print(f"❌ Erreur lors de la création de la table de sauvegarde : {e}")
            conn.rollback()
            return None
        finally:
            cursor.close()
            conn.close()
    else:
        print("❌ Impossible de créer la table de sauvegarde : connexion à la base de données échouée.")
        return None

def init_db():
    """
    Initialise la table flight_schedules dans PostgreSQL, la créant si elle n'existe pas
    et ajoutant une contrainte d'unicité pour les UPSERTs.
    """
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS flight_schedules (
                    id SERIAL PRIMARY KEY,
                    total_journey_duration TEXT,
                    airline_id TEXT,
                    flight_number TEXT,
                    origin_airport TEXT,
                    destination_airport TEXT,
                    scheduled_departure_time_local TEXT,
                    flight_date TEXT,
                    scheduled_arrival_time_local TEXT,
                    aircraft_code TEXT,
                    departure_terminal TEXT,
                    arrival_terminal TEXT,
                    record_date TEXT
                );
                -- Ajout de la contrainte UNIQUE si elle n'existe pas déjà
                -- Ceci est crucial pour le fonctionnement de l'UPSERT
                DO $$ BEGIN
                    IF NOT EXISTS (
                        SELECT 1
                        FROM pg_constraint
                        WHERE conname = 'unique_flight_schedule_per_day'
                        AND conrelid = 'flight_schedules'::regclass
                    ) THEN
                        ALTER TABLE flight_schedules
                        ADD CONSTRAINT unique_flight_schedule_per_day UNIQUE (
                            airline_id,
                            flight_number,
                            origin_airport,
                            destination_airport,
                            flight_date
                        );
                        RAISE NOTICE 'Contrainte unique ajoutée à flight_schedules.';
                    END IF;
                END $$;
            """)
            conn.commit()
            cursor.close()
            conn.close()
            print("✅ Table flight_schedules vérifiée/créée et contrainte d'unicité ajoutée (si nécessaire) dans PostgreSQL.")
        except psycopg2.Error as e:
            print(f"❌ Erreur lors de l'initialisation de la base de données ou de l'ajout de la contrainte : {e}")
            if conn:
                conn.rollback()
            if cursor:
                cursor.close()
            if conn:
                conn.close()
            sys.exit(1) # Arrêter le script si l'initialisation échoue
    else:
        print("❌ Impossible d'initialiser la base de données : connexion échouée.")
        sys.exit(1) # Arrêter le script si la connexion échoue

def get_access_token():
    """
    Récupère un jeton d'accès OAuth2 de l'API Lufthansa.
    """
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    data = {
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "grant_type": "client_credentials"
    }
    try:
        print("Tentative de récupération du token d'accès...")
        response = requests.post(TOKEN_URL, headers=headers, data=data)
        response.raise_for_status() # Lève une exception si le statut HTTP est un code d'erreur
        access_token = response.json()["access_token"]
        print("✅ Token obtenu avec succès.")
        return access_token
    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur lors de la récupération du token : {e}")
        return None

def get_flight_schedule(token, airline_id, flight_number, date, origin_airport_code, destination_airport_code):
    """
    Récupère les informations d'horaire pour un vol spécifique à une date donnée.
    """
    url = f"{SCHEDULES_API_URL}/{origin_airport_code}/{destination_airport_code}/{date}?flightNumber={flight_number}&airlineID={airline_id}"
    headers = {"Authorization": f"Bearer {token}"}
    print(f"\nRequête URL pour l'horaire : {url}")
    try:
        response = requests.get(url, headers=headers)
        print(f"Code de statut HTTP de la réponse Schedule : {response.status_code}")
        response.raise_for_status() # Lève une exception pour les codes d'état HTTP d'erreur
        return response.json()
    except requests.exceptions.HTTPError as e:
        if response.status_code == 404:
            print(f"ℹ️ Aucun horaire trouvé pour le vol {airline_id}{flight_number} de {origin_airport_code} à {destination_airport_code} le {date} (Code 404).")
        else:
            print(f"❌ Erreur HTTP {response.status_code} pour l'horaire du vol {airline_id}{flight_number} le {date}: {e}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur de connexion ou autre requête pour l'horaire du vol {airline_id}{flight_number} le {date}: {e}")
        return None

def parse_flight_schedule(schedule_json):
    """
    Parse les données JSON de l'horaire de vol et extrait les informations pertinentes.
    """
    parsed_data = {}
    if not schedule_json:
        return parsed_data

    schedule_resource = schedule_json.get("ScheduleResource", {})
    schedules = schedule_resource.get("Schedule", [])

    if not schedules:
        print("⚠️ Le JSON d'horaire ne contient pas de données de Schedule dans ScheduleResource.Schedule.")
        return parsed_data

    # On ne traite que le premier segment du vol pour l'horaire global
    schedule_item = schedules[0]

    flight_data_raw = schedule_item.get("Flight")
    if isinstance(flight_data_raw, dict):
        flight_segments = [flight_data_raw]
    elif isinstance(flight_data_raw, list):
        flight_segments = flight_data_raw
    else:
        print("⚠️ Structure de 'Flight' inattendue dans le JSON d'horaire.")
        return parsed_data

    if not flight_segments:
        print("⚠️ Aucune donnée de segment de vol trouvée dans Schedule.Flight.")
        return parsed_data

    first_segment = flight_segments[0] # Prendre le premier segment si plusieurs sont listés

    departure = first_segment.get("Departure", {})
    arrival = first_segment.get("Arrival", {})
    marketing_carrier = first_segment.get("MarketingCarrier", {})
    equipment = first_segment.get("Equipment", {})

    parsed_data["total_journey_duration"] = schedule_item.get("TotalJourney", {}).get("Duration", "N/A")
    parsed_data["airline_id"] = marketing_carrier.get("AirlineID", "N/A")
    parsed_data["flight_number"] = marketing_carrier.get("FlightNumber", "N/A")
    parsed_data["origin_airport"] = departure.get("AirportCode", "N/A")
    parsed_data["destination_airport"] = arrival.get("AirportCode", "N/A")

    departure_datetime_str = departure.get("ScheduledTimeLocal", {}).get("DateTime", "")
    parsed_data["scheduled_departure_time_local"] = departure_datetime_str

    if departure_datetime_str and 'T' in departure_datetime_str:
        parsed_data["flight_date"] = departure_datetime_str.split('T')[0]
    else:
        parsed_data["flight_date"] = "N/A"

    parsed_data["scheduled_arrival_time_local"] = arrival.get("ScheduledTimeLocal", {}).get("DateTime", "N/A")
    parsed_data["aircraft_code"] = equipment.get("AircraftCode", "N/A")
    parsed_data["departure_terminal"] = departure.get("Terminal", {}).get("Name", "N/A")
    parsed_data["arrival_terminal"] = arrival.get("Terminal", {}).get("Name", "N/A")

    parsed_data["record_date"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    return parsed_data

def save_to_db(data):
    """
    Sauvegarde ou met à jour les données d'horaire de vol dans la table flight_schedules
    en utilisant une opération UPSERT (INSERT ON CONFLICT UPDATE).
    """
    if not data:
        print("Aucune donnée à sauvegarder dans la base de données.")
        return

    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            columns = ", ".join(data.keys())
            placeholders = ", ".join([f"%({key})s" for key in data.keys()])

            # Clé unique pour l'UPSERT : combinaison de plusieurs champs pour un horaire unique
            # (airline_id, flight_number, origin_airport, destination_airport, flight_date)
            unique_constraint_cols = ['airline_id', 'flight_number', 'origin_airport', 'destination_airport', 'flight_date']

            # Préparer la liste des colonnes à mettre à jour en cas de conflit.
            # On exclut les colonnes qui font partie de la contrainte UNIQUE et 'id'.
            update_cols = [
                f"{col}=EXCLUDED.{col}"
                for col in data.keys()
                if col not in ['id'] + unique_constraint_cols + ['record_date'] # Exclure record_date pour l'ajouter explicitement
            ]
            # Assurez-vous que record_date est toujours mis à jour avec la dernière date/heure de l'enregistrement
            update_cols.append("record_date=EXCLUDED.record_date")
            update_clause = ", ".join(update_cols)

            query = f"""
                INSERT INTO flight_schedules ({columns})
                VALUES ({placeholders})
                ON CONFLICT ({', '.join(unique_constraint_cols)}) DO UPDATE SET
                    {update_clause};
            """
            cursor.execute(query, data)
            conn.commit()
            print(f"✅ Données d'horaire de vol UPSERTED (insérées/mises à jour) dans PostgreSQL pour {data.get('airline_id')}{data.get('flight_number')} du {data.get('flight_date')}.")
        except psycopg2.Error as e:
            print(f"❌ Erreur lors de l'écriture (UPSERT) dans la base de données : {e}")
            conn.rollback() # Annuler la transaction en cas d'erreur
        finally:
            cursor.close()
            conn.close() # Fermer la connexion ici

# === Programme Principal pour la collecte des vols ===
if __name__ == "__main__":
    # --- PHASE DE MIGRATION INITIALE : SAUVEGARDE ET NETTOYAGE ---
    # Cette section est à utiliser une SEULE FOIS pour la migration de votre base de données.
    # Décommentez les lignes ci-dessous, exécutez le script, puis commentez-les à nouveau.
    # backup_name = create_backup_table_schedules()
    # if backup_name:
    #     print(f"La table de sauvegarde '{backup_name}' a été créée. Veuillez maintenant exécuter la requête SQL de nettoyage des doublons via PGAdmin.")
    #     print("Une fois les doublons supprimés, vous pourrez relancer ce script sans cette section commentée.")
    #     sys.exit(0) # Quitte après la sauvegarde, en attendant le nettoyage manuel
    # else:
    #     print("Échec de la création de la table de sauvegarde. Le script s'arrête.")
    #     sys.exit(1) # Arrêter le script si la sauvegarde initiale échoue

    # --- PHASE DE PRODUCTION : INITIALISATION ET COLLECTE QUOTIDIENNE ---
    # La fonction init_db() vérifiera/créera la table et la contrainte d'unicité.
    # Si des doublons existent qui empêchent l'ajout de la contrainte, le script s'arrêtera.
    init_db()

    access_token = get_access_token()

    if access_token:
        # Définir les dates cibles : J-1 (hier), J (aujourd'hui), J+1 (demain)
        # Ces dates correspondent à la plage collectée par le script `status`.
        today = datetime.now().date()
        dates_to_collect_schedules = [
            today - timedelta(days=1) #, # Hier (J-1)
            #today,                     # Aujourd'hui (J)
            #today + timedelta(days=1)  # Demain (J+1)
        ]

        # Trier les dates pour les traiter dans l'ordre chronologique (optionnel, mais propre)
        dates_to_collect_schedules = sorted(list(set(dates_to_collect_schedules)))


        for current_date in dates_to_collect_schedules:
            date_str = current_date.strftime("%Y-%m-%d")

            print(f"\n--- Début de la récupération des horaires pour les vols du {date_str} ---")

            # Ouvrir une nouvelle connexion à la base de données pour chaque jour pour éviter les problèmes de longue durée
            conn = get_db_connection()
            if not conn:
                print(f"❌ Impossible de récupérer les horaires pour {date_str} : connexion à la base de données échouée. Passage à la date suivante.")
                continue # Passer à la prochaine date

            try:
                cursor = conn.cursor()
                # Sélectionne les vols distincts de flight_status pour la date actuelle de la boucle.
                # Nous filtrons les entrées où les identifiants clés (airline_id, flight_number, etc.)
                # sont soit NULL, soit 'N/A', car ils sont nécessaires pour la requête API.
                cursor.execute("""
                    SELECT DISTINCT airline_id, flight_number, departure_airport_code, arrival_airport_code
                    FROM flight_status
                    WHERE flight_date = %s
                    AND airline_id IS NOT NULL AND airline_id != 'N/A'
                    AND flight_number IS NOT NULL AND flight_number != 'N/A'
                    AND departure_airport_code IS NOT NULL AND departure_airport_code != 'N/A'
                    AND arrival_airport_code IS NOT NULL AND arrival_airport_code != 'N/A'
                """, (date_str,))
                flights_to_process = cursor.fetchall()
                cursor.close()

                if not flights_to_process:
                    print(f"ℹ️ Aucune donnée de vol VALIDE trouvée pour le {date_str} dans la table flight_status pour la recherche d'horaires.")
                    conn.close() # Fermer la connexion même s'il n'y a pas de vols
                    continue # Passer à la prochaine date

                for flight_info in flights_to_process:
                    airline_id, flight_number, departure_airport_code, arrival_airport_code = flight_info

                    print(f"  Traitement du vol : {airline_id}{flight_number} ({departure_airport_code}-{arrival_airport_code}) pour le {date_str}")

                    schedule_data_raw = get_flight_schedule(
                        access_token,
                        airline_id,
                        flight_number,
                        date_str,
                        departure_airport_code,
                        arrival_airport_code
                    )

                    if schedule_data_raw:
                        parsed_schedule = parse_flight_schedule(schedule_data_raw)
                        if parsed_schedule:
                            save_to_db(parsed_schedule) # Appel à la fonction UPSERT
                        else:
                            print(f"    ❌ Le parsing de l'horaire pour {airline_id}{flight_number} le {date_str} a échoué (données vides ou structure inattendue).")
                    else:
                        print(f"    ❌ Échec de la récupération de l'horaire pour le vol {airline_id}{flight_number} le {date_str} (API a retourné un code d'erreur ou pas de données).")

                    time.sleep(0.5) # Pause pour respecter les limites de l'API et éviter le "rate limiting"
            except Exception as e:
                print(f"❌ Erreur inattendue lors du traitement des horaires pour la date {date_str}: {e}")
            finally:
                if conn:
                    conn.close() # S'assurer que la connexion est fermée après chaque date, qu'il y ait eu une erreur ou non.

        print(f"\n--- Fin de la collecte des horaires pour toutes les dates cibles (J-1, J, J+1). ---")
    else:
        print("\nImpossible de continuer sans token d'accès. Veuillez vérifier vos identifiants API.")
