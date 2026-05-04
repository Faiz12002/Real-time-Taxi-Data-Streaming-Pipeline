import time
import datetime
import os
import csv
from pymongo import MongoClient

# --- CONFIGURATION ---
MONGO_URI = "mongodb://localhost:27017/"
DB_NAME = "taxi_db"
COLLECTION_NAME = "taxi_events"
REFRESH_RATE_SEC = 5

# Fichiers de sortie
HEATMAP_CSV = "heatmap_output.csv"
LATENCY_CSV = "latency_log.csv"

# Connexion
client = MongoClient(MONGO_URI)
db = client[DB_NAME]
collection = db[COLLECTION_NAME]

def init_latency_log():
    """Initialise le fichier CSV de latence avec les en-têtes."""
    try:
        with open(LATENCY_CSV, mode='w', newline='', encoding='utf-8') as file:
            writer = csv.writer(file)
            writer.writerow(["timestamp", "total_docs", "query_name", "latency_ms"])
        print(f"📝 Fichier de log initialisé : {LATENCY_CSV}")
    except Exception as e:
        print(f"⚠️ Erreur création log latence : {e}")

def log_latency(query_name, latency, total_docs):
    """Ajoute une ligne dans le fichier de log."""
    try:
        with open(LATENCY_CSV, mode='a', newline='', encoding='utf-8') as file:
            writer = csv.writer(file)
            timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            writer.writerow([timestamp, total_docs, query_name, round(latency, 2)])
    except Exception as e:
        print(f"Erreur écriture log: {e}")

def get_pipelines():
    return {
        # 1. Top Zones par revenus horaires
        "1. Top Zones/Heure (Revenue)": [
            {"$match": {"pickup_datetime": {"$ne": None}}}, 
            {"$group": {
                "_id": {
                    "zone": "$pickup_location.pickup_zone",
                    "hour": { 
                        "$dateToString": { "format": "%Y-%m-%d %H:00", "date": "$pickup_datetime" } 
                    }
                },
                "hourly_revenue": {"$sum": "$metrics.fare_amount"},
                "trip_count": {"$sum": 1}
            }},
            {"$sort": {"hourly_revenue": -1}},
            {"$limit": 5}
        ],

        # 2. KPIs Globaux (Vitesse & Passagers)
        "2. KPIs Globaux": [
            {"$group": {
                "_id": None,
                "avg_speed_kmh": {"$avg": "$metrics.speed_kmh"},
                "avg_passengers": {"$avg": "$metadata.passenger_count"},
                "total_trips": {"$sum": 1}
            }}
        ]
    }

def export_heatmap_csv():
    """Génère et sauvegarde la heatmap quand on arrête le script."""
    print(f"\n💾 Génération de la Heatmap vers '{HEATMAP_CSV}'...")
    
    pipeline = [
        {"$group": {
            "_id": {
                "lat": {"$round": ["$pickup_location.pickup_latitude", 3]},
                "lon": {"$round": ["$pickup_location.pickup_longitude", 3]}
            },
            "intensity": {"$sum": 1}
        }},
        {"$match": {"intensity": {"$gt": 0}}},
        {"$sort": {"intensity": -1}}
    ]

    try:
        results = list(collection.aggregate(pipeline))

        if not results:
            print("⚠️ Aucune donnée à exporter.")
            return

        with open(HEATMAP_CSV, mode='w', newline='', encoding='utf-8') as file:
            writer = csv.writer(file)
            writer.writerow(["latitude", "longitude", "intensity"])

            for doc in results:
                lat = doc["_id"].get("lat")
                lon = doc["_id"].get("lon")
                count = doc["intensity"]
                if lat and lon:
                    writer.writerow([lat, lon, count])

        print(f"✅ Succès ! {len(results)} points géographiques exportés.")
        print(f"👉 Vous pouvez ouvrir ce fichier sur http://kepler.gl/demo pour voir la carte.")

    except Exception as e:
        print(f"❌ Erreur lors de l'export : {e}")

def clear_screen():
    os.system('cls' if os.name == 'nt' else 'clear')

def run_realtime_monitor():
    # Initialisation du fichier de log
    init_latency_log()

    print(f"📡 Démarrage du Monitoring sur {DB_NAME}.{COLLECTION_NAME}...")
    print("Appuyez sur CTRL+C pour arrêter et sauvegarder la heatmap.\n")

    try:
        while True:
            # Récupération du volume actuel AVANT les requêtes
            try:
                current_total_docs = collection.count_documents({})
            except:
                current_total_docs = 0

            pipelines = get_pipelines()
            results_display = []

            # --- Exécution des requêtes ---
            for name, pipeline in pipelines.items():
                start_ts = time.time()
                try:
                    data = list(collection.aggregate(pipeline))
                except Exception as e:
                    data = []
                    print(f"Err: {e}")

                # Calcul Latence
                latency = (time.time() - start_ts) * 1000

                # Sauvegarde dans le CSV
                log_latency(name, latency, current_total_docs)

                results_display.append((name, latency, data))

            # --- Affichage Console ---
            clear_screen()
            print(f"🔴 LIVE DASHBOARD - {datetime.datetime.now().strftime('%H:%M:%S')}")
            print(f"📥 Docs Total: {current_total_docs:,}")
            print("=" * 60)

            for name, latency, data in results_display:
                print(f"📊 {name} ({latency:.1f} ms)")
                if not data:
                    print("   (Pas de données)")
                for item in data:
                    if "Top Zones" in name:
                        zone = item['_id'].get('zone', 'N/A')
                        hour = item['_id'].get('hour', 'N/A')
                        rev = item.get('hourly_revenue', 0)
                        print(f"   👉 {hour} | Zone: {zone:<15} | Revenu: ${rev:,.2f}")
                    else:
                        metrics_str = []
                        for k, v in item.items():
                            if k == "_id": continue
                            val_fmt = f"{v:.2f}" if isinstance(v, float) else f"{v}"
                            metrics_str.append(f"{k}: {val_fmt}")
                        print(f"   👉 {', '.join(metrics_str)}")
                print("-" * 30)

            time.sleep(REFRESH_RATE_SEC)

    except KeyboardInterrupt:
        export_heatmap_csv()
        print("👋 Au revoir.")

if __name__ == "__main__":
    run_realtime_monitor()