
#####script status à verifier ###### dates_to_collect = [today - timedelta(days=1), today, today + timedelta(days=1)] # à modifier ####

import requests
import json
import psycopg2
from datetime import datetime, timedelta
import os
import time
import sys # Ajouté pour sys.exit()

# === Lufthansa API Credentials ===
# Remplacez ces valeurs par vos vrais identifiants !
CLIENT_ID = "69sqsa2v76puspgjr894mp8tg"
CLIENT_SECRET = "RG4nwjr4Ry"
TOKEN_URL = "https://api.lufthansa.com/v1/oauth/token"
BASE_URL = "https://api.lufthansa.com/v1"
STATUS_API_URL = f"{BASE_URL}/operations/flightstatus"

# === Configuration de la base de données PostgreSQL ===
DB_HOST = "db"
DB_NAME = "flight_data_db"
DB_USER = "user"
DB_PASSWORD = "password"

def get_db_connection( ):
    conn = None
    try:
        conn = psycopg2.connect(host=DB_HOST, database=DB_NAME, user=DB_USER, password=DB_PASSWORD)
        return conn
    except psycopg2.Error as e:
        print(f"❌ Erreur de connexion à la base de données PostgreSQL : {e}")
        return None

def init_db():
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS flight_status (
                    id SERIAL PRIMARY KEY,
                    status_code TEXT,
                    status_description TEXT,
                    actual_departure_time_local TEXT,
                    estimated_departure_time_local TEXT,
                    actual_arrival_time_local TEXT,
                    estimated_arrival_time_local TEXT,
                    airline_id TEXT,
                    flight_number TEXT,
                    full_flight_number TEXT,
                    departure_airport_code TEXT,
                    arrival_airport_code TEXT,
                    flight_date TEXT,
                    aircraft_code_status TEXT,
                    record_date TEXT
                );
                DO $$ BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM pg_constraint
                        WHERE conname = 'unique_flight_status_per_day' AND conrelid = 'flight_status'::regclass
                    ) THEN
                        ALTER TABLE flight_status
                        ADD CONSTRAINT unique_flight_status_per_day UNIQUE (full_flight_number, flight_date);
                        RAISE NOTICE 'Contrainte unique ajoutée à flight_status.';
                    END IF;
                END $$;
            """)
            conn.commit()
            cursor.close()
            conn.close()
            print("✅ Table flight_status vérifiée/créée et contrainte d'unicité ajoutée (si nécessaire) dans PostgreSQL.")
        except psycopg2.Error as e:
            print(f"❌ Erreur lors de l'initialisation de la base de données : {e}")
            if conn: conn.rollback()
            if cursor: cursor.close()
            if conn: conn.close()
            sys.exit(1)
    else:
        print("❌ Impossible d'initialiser la base de données : connexion échouée.")
        sys.exit(1)

def get_access_token():
    headers = {"Content-Type": "application/x-www-form-urlencoded"}
    data = {"client_id": CLIENT_ID, "client_secret": CLIENT_SECRET, "grant_type": "client_credentials"}
    try:
        print("Tentative de récupération du token d'accès...")
        response = requests.post(TOKEN_URL, headers=headers, data=data)
        response.raise_for_status()
        access_token = response.json()["access_token"]
        print("✅ Token obtenu avec succès.")
        return access_token
    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur lors de la récupération du token : {e}")
        return None

def get_single_flight_status(token, full_flight_number, date):
    url = f"{STATUS_API_URL}/{full_flight_number}/{date}"
    headers = {"Authorization": f"Bearer {token}"}
    print(f"\nRequête URL pour le statut : {url}")
    try:
        response = requests.get(url, headers=headers)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as e:
        if response.status_code == 404:
            print(f"ℹ️ Aucun statut trouvé pour le vol {full_flight_number} à la date {date} (Vol non trouvé).")
        else:
            print(f"❌ Erreur HTTP {response.status_code} pour le vol {full_flight_number} à la date {date} : {e}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"❌ Erreur de connexion pour le vol {full_flight_number} à la date {date} : {e}")
        return None

def parse_single_flight_status(status_json):
    if not status_json: return {}
    try:
        flight_data = status_json["FlightStatusResource"]["Flights"]["Flight"][0]
        parsed_data = {}
        departure = flight_data["Departure"]
        arrival = flight_data["Arrival"]
        carrier = flight_data.get("MarketingCarrier", flight_data.get("OperatingCarrier", {}))

        parsed_data["status_code"] = flight_data["FlightStatus"].get("Code", "N/A")
        parsed_data["status_description"] = flight_data["FlightStatus"].get("Definition", "N/A")
        parsed_data["actual_departure_time_local"] = departure.get("ActualTimeLocal", {}).get("DateTime", "N/A")
        parsed_data["estimated_departure_time_local"] = departure.get("EstimatedTimeLocal", {}).get("DateTime", "N/A")
        parsed_data["actual_arrival_time_local"] = arrival.get("ActualTimeLocal", {}).get("DateTime", "N/A")
        parsed_data["estimated_arrival_time_local"] = arrival.get("EstimatedTimeLocal", {}).get("DateTime", "N/A")
        parsed_data["airline_id"] = carrier.get("AirlineID", "N/A")
        parsed_data["flight_number"] = carrier.get("FlightNumber", "N/A")
        parsed_data["full_flight_number"] = f"{parsed_data['airline_id']}{parsed_data['flight_number']}"
        parsed_data["departure_airport_code"] = departure.get("AirportCode", "N/A")
        parsed_data["arrival_airport_code"] = arrival.get("AirportCode", "N/A")
        parsed_data["flight_date"] = departure.get("ScheduledTimeLocal", {}).get("DateTime", "N/A").split('T')[0]
        parsed_data["aircraft_code_status"] = flight_data.get("Equipment", {}).get("AircraftCode", "N/A")
        parsed_data["record_date"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        return parsed_data
    except (KeyError, IndexError) as e:
        print(f"Erreur de parsing de la réponse JSON : {e}")
        return {}

def save_to_db(data):
    if not data:
        print("Aucune donnée à sauvegarder.")
        return
    conn = get_db_connection()
    if conn:
        cursor = conn.cursor()
        try:
            columns = ", ".join(data.keys())
            placeholders = ", ".join([f"%({key})s" for key in data.keys()])
            update_clause = ", ".join([f"{col}=EXCLUDED.{col}" for col in data if col not in ['full_flight_number', 'flight_date']])
            query = f"INSERT INTO flight_status ({columns}) VALUES ({placeholders}) ON CONFLICT (full_flight_number, flight_date) DO UPDATE SET {update_clause};"
            cursor.execute(query, data)
            conn.commit()
            print(f"✅ Données UPSERTED pour le vol {data.get('full_flight_number')} du {data.get('flight_date')}.")
        except psycopg2.Error as e:
            print(f"❌ Erreur lors de l'écriture (UPSERT) dans la base de données : {e}")
            conn.rollback()
        finally:
            cursor.close()
            conn.close()

if __name__ == "__main__":
    init_db()
    access_token = get_access_token()
    if access_token:
        today = datetime.now().date()
        dates_to_collect = [today - timedelta(days=1)]

        # --- LISTE DE VOLS COMPLÈTE ET FUSIONNÉE ---
        # Cette liste combine votre liste originale avec les nouvelles suggestions
        # pour une collecte de données maximale. Les doublons ont été supprimés.
        flights_to_monitor = [
            # === Section 1: Votre liste originale (conservée) ===
            "LH094", "LH100", "LH101", "LH102", "LH103",
            "LH2000", "LH2001", "LH2004", "LH2031",
            "LH400", "LH401", "LH454", "LH455", "LH457",
            "LH900", "LH901", "LH904", "LH905", "LH921", "LH924",
            "LH414", "LH415", "LH430", "LH431", "LH440", "LH441",
            "LH446", "LH447", "LH470", "LH471", "LH480", "LH481",
            "LH572", "LH573", "LH630", "LH631", "LH690", "LH691",
            "LH720", "LH721", "LH726", "LH727", "LH730", "LH731",
            "LH772", "LH773", "LH458", "LH459", "LH488", "LH489",
            "LH764", "LH765", "LH792", "LH793", "LH1950", "LH1951",

            # === Section 2: Nouveaux ajouts (sans doublons) ===
            # Nouveaux vols Lufthansa (LH)
            "LH490", "LH491", # Seattle
            "LH712", "LH713", # Shanghai (autre numéro)
            "LH778", "LH779", # Singapour
            "LH760", "LH761", # Delhi (autre numéro)
            "LH1020", "LH1021",# Paris CDG
            "LH1844", "LH1845",# Berlin
            "LH410", "LH411", # Munich <-> New York JFK
            "LH2376", "LH2377",# Munich <-> Amsterdam
            "LH2478", "LH2479",# Munich <-> Londres LHR

            # Nouveaux vols Partenaires Star Alliance
            "UA960", "UA961", "UA907", "UA906", "UA8838", "UA8839", # United
            "AC872", "AC873", "AC840", "AC841", # Air Canada
            "LX1072", "LX1073", "LX976", "LX977", # Swiss
            "OS127", "OS128"  # Austrian
        ]

        for target_date in dates_to_collect:
            target_date_str = target_date.strftime("%Y-%m-%d")
            print(f"\n--- Début de la collecte pour la date : {target_date_str} ---")
            for full_flight_number in flights_to_monitor:
                print(f"  Traitement du vol : {full_flight_number} pour le {target_date_str}")
                status_data_raw = get_single_flight_status(access_token, full_flight_number, target_date_str)
                if status_data_raw:
                    parsed_status = parse_single_flight_status(status_data_raw)
                    if parsed_status:
                        save_to_db(parsed_status)
                    else:
                        print(f"    ❌ Le parsing a échoué pour {full_flight_number}.")
                else:
                    print(f"    ℹ️ Pas de données récupérées pour {full_flight_number} (peut-être non opéré ce jour-là).")
                time.sleep(0.5)
            print(f"\n--- Fin de la collecte pour le {target_date_str}. ---")
    else:
        print("\nImpossible de continuer sans token d'accès.")

