import json
import time
import uuid
import numpy as np
from datetime import datetime
from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, BatchType
from cassandra import ConsistencyLevel

# --- CONFIG ---
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "taxi.raw"
CASSANDRA_HOSTS = ["127.0.0.1"]
TOTAL_EVENTS = 10000  # Volume du test

# Connexion
print("🔹 Connexion à Cassandra...")
cluster = Cluster(CASSANDRA_HOSTS)
session = cluster.connect("taxi")

# 1. SETUP DES TABLES (DROP & CREATE)
print("🔹 Création des schémas de test...")
schemas = {
    "strategy_loc_time": """
        CREATE TABLE IF NOT EXISTS test_loc_time (
            partition_key text,
            trip_id int,
            fare float,
            PRIMARY KEY ((partition_key), trip_id)
        )
    """,
    "strategy_time_bucket": """
        CREATE TABLE IF NOT EXISTS test_time_bucket (
            bucket_key text,
            trip_id int,
            fare float,
            PRIMARY KEY ((bucket_key), trip_id)
        )
    """,
    "strategy_random": """
        CREATE TABLE IF NOT EXISTS test_random (
            random_key uuid,
            trip_id int,
            fare float,
            PRIMARY KEY ((random_key), trip_id)
        )
    """
}

for name, ddl in schemas.items():
    table_name = "test_" + name.split("_", 1)[1]
    session.execute(f"DROP TABLE IF EXISTS {table_name}")
    session.execute(ddl)

# Prepared Statements
stmt_loc = session.prepare("INSERT INTO test_loc_time (partition_key, trip_id, fare) VALUES (?, ?, ?)")
stmt_time = session.prepare("INSERT INTO test_time_bucket (bucket_key, trip_id, fare) VALUES (?, ?, ?)")
stmt_rand = session.prepare("INSERT INTO test_random (random_key, trip_id, fare) VALUES (?, ?, ?)")

# Métriques
latencies = {"loc_time": [], "time_bucket": [], "random": []}
partition_counts = {"loc_time": {}, "time_bucket": {}, "random": {}}

# --- CONSUMER ---
consumer = KafkaConsumer(
    TOPIC, bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset="earliest", value_deserializer=lambda v: json.loads(v.decode())
)

print(f"🚀 Début du test sur {TOTAL_EVENTS} événements...")

count = 0
for msg in consumer:
    count += 1
    data = msg.value

    # Extraction données
    trip_id = int(data.get("trip_id", 0))
    fare = float(data.get("fare_amount", 0))
    dt = datetime.strptime(data["pickup_datetime"], "%Y-%m-%d %H:%M:%S")

    # --- DÉFINITION DES CLÉS ---

    # 1. Borough + Hour (ex: 'Manhattan_2024-01-01-18')
    borough = data["pickup_location"]["pickup_borough"]
    hour_str = dt.strftime("%Y-%m-%d-%H")
    key_loc = f"{borough}_{hour_str}"

    # 2. Time Bucket (ex: '2024-01-01-18-15' pour fenêtre de 15min)
    minute_bucket = (dt.minute // 15) * 15
    key_bucket = f"{dt.strftime('%Y-%m-%d-%H')}-{minute_bucket}"

    # 3. Random UUID
    key_rand = uuid.uuid4()

    # --- MESURE DES INSERTIONS ---

    # Test 1: Loc + Time
    t0 = time.time()
    session.execute(stmt_loc, (key_loc, trip_id, fare))
    latencies["loc_time"].append(time.time() - t0)
    partition_counts["loc_time"][key_loc] = partition_counts["loc_time"].get(key_loc, 0) + 1

    # Test 2: Time Bucket
    t0 = time.time()
    session.execute(stmt_time, (key_bucket, trip_id, fare))
    latencies["time_bucket"].append(time.time() - t0)
    partition_counts["time_bucket"][key_bucket] = partition_counts["time_bucket"].get(key_bucket, 0) + 1

    # Test 3: Random
    t0 = time.time()
    session.execute(stmt_rand, (key_rand, trip_id, fare))
    latencies["random"].append(time.time() - t0)
    # On ne compte pas les partitions random car elles sont uniques par définition

    if count >= TOTAL_EVENTS:
        break

# --- RÉSULTATS ---
print("\n" + "="*60)
print(f"📊 RÉSULTATS DE PARTITIONNEMENT ({TOTAL_EVENTS} events)")
print("="*60)

for strategy in ["loc_time", "time_bucket", "random"]:
    lats = np.array(latencies[strategy]) * 1000 # ms
    print(f"\n🔹 Stratégie: {strategy.upper()}")
    print(f"   Latence Moyenne : {np.mean(lats):.2f} ms")
    print(f"   Latence P99     : {np.percentile(lats, 99):.2f} ms")

    # Analyse des Hotspots
    if strategy != "random":
        counts = list(partition_counts[strategy].values())
        max_part = max(counts)
        avg_part = np.mean(counts)
        skew_ratio = max_part / avg_part if avg_part > 0 else 0

        print(f"   👉 Hotspot Analysis:")
        print(f"      Plus grosse partition : {max_part} lignes")
        print(f"      Moyenne par partition : {avg_part:.1f} lignes")
        print(f"      Skew Ratio (Déséquilibre): {skew_ratio:.2f}x (1.0 = Parfait)")

        # Afficher la partition la plus chaude
        hottest_key = max(partition_counts[strategy], key=partition_counts[strategy].get)
        print(f"      🔥 Partition la plus chaude: '{hottest_key}'")

print("\n" + "="*60)
cluster.shutdown()