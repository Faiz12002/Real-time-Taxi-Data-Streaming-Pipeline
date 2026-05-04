import time
import random
import datetime
import threading
from pymongo import MongoClient

# --- CONFIGURATION ---
MONGO_URI = "mongodb://localhost:27017/" # Mongos
DB_NAME = "taxi_db"
COLLECTION_NAME = "taxi_events"
TOTAL_DOCS_TO_INSERT = 200000  # Volume total par test
BATCH_SIZE = 1000              # Insertion par paquets pour la perf

client = MongoClient(MONGO_URI)
db = client[DB_NAME]
collection = db[COLLECTION_NAME]

def generate_batch(size):
    data = []
    for _ in range(size):
        doc = {
            "pickup_datetime": datetime.datetime.now(),
            "pickup_location": {
                "pickup_zone": "Test Zone",
                "pickup_latitude": 40.7 + random.uniform(-0.1, 0.1),
                "pickup_longitude": -74.0 + random.uniform(-0.1, 0.1)
            },
            "metrics": {
                "fare_amount": random.uniform(10, 50),
                "speed_kmh": random.uniform(20, 80)
            },
            "metadata": {
                "passenger_count": random.randint(1, 4),
                # CRUCIAL : C'est votre Shard Key !
                "pickup_borough_id": random.randint(1, 1000)
            }
        }
        data.append(doc)
    return data

def run_ingest_test():
    print(f"🚀 Démarrage du test d'ingestion : {TOTAL_DOCS_TO_INSERT} docs...")

    start_time = time.time()
    inserted_count = 0

    try:
        while inserted_count < TOTAL_DOCS_TO_INSERT:
            batch = generate_batch(BATCH_SIZE)
            collection.insert_many(batch)
            inserted_count += BATCH_SIZE

            # Petit print de progression
            # if inserted_count % 10000 == 0:
            print(f"   ... {inserted_count} insérés")

    except Exception as e:
        print(f"❌ Erreur: {e}")

    end_time = time.time()
    duration = end_time - start_time
    throughput = TOTAL_DOCS_TO_INSERT / duration

    print(f"✅ Terminé en {duration:.2f} secondes.")
    print(f"📊 DÉBIT D'INGESTION : {throughput:.0f} docs/sec")

    return throughput

if __name__ == "__main__":
    # Nettoyage préalable pour ne pas fausser le test
    collection.delete_many({})
    run_ingest_test()