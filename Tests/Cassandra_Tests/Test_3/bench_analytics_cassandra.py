import time
import numpy as np
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from cassandra import ConsistencyLevel

# --- CONFIG ---
CASSANDRA_HOSTS = ["127.0.0.1"]
KEYSPACE = "taxi"

# Cibles de test (doivent exister dans vos données)
# Assurez-vous d'avoir ingéré des données pour ces dates/lieux
TARGET_BOROUGH = "Manhattan"
# Adaptez l'heure à vos données générées (ex: format du producer)
TARGET_HOUR = "2024-01-01 18"

print("🔹 Connexion à Cassandra...")
cluster = Cluster(CASSANDRA_HOSTS)
session = cluster.connect(KEYSPACE)

# --- 1. APPROCHE NAÏVE (Lectures brutes) ---
# On récupère TOUTES les courses individuelles pour faire la somme manuellement
raw_query = SimpleStatement(f"""
    SELECT fare_amount FROM trips_by_borough_hour
    WHERE pickup_borough = '{TARGET_BOROUGH}'
    AND pickup_hour = '{TARGET_HOUR}'
""", consistency_level=ConsistencyLevel.ONE)

# --- 2. APPROCHE OPTIMISÉE (Table Secondaire / Counter) ---
# On récupère juste la valeur pré-agrégée
optimized_query = SimpleStatement(f"""
    SELECT total_revenue FROM trips_revenue_by_borough_hour
    WHERE pickup_borough = '{TARGET_BOROUGH}'
    AND pickup_hour = '{TARGET_HOUR}'
""", consistency_level=ConsistencyLevel.ONE)

def run_benchmark(iterations=20):
    raw_times = []
    opt_times = []

    print(f"\n🚀 Démarrage du Benchmark Analytique ({iterations} itérations)...")
    print(f"   Cible : {TARGET_BOROUGH} @ {TARGET_HOUR}")

    # Warmup
    try:
        session.execute(raw_query)
        session.execute(optimized_query)
    except Exception as e:
        print(f"❌ Erreur lors du warmup (Pas de données ?) : {e}")
        return

    for i in range(iterations):
        # Mesure Raw
        t0 = time.time()
        rows = session.execute(raw_query)
        # Simulation du calcul applicatif (Cassandra ne fait pas de SUM natif efficace)
        total_raw = sum(row.fare_amount for row in rows)
        t1 = time.time()
        raw_times.append((t1 - t0) * 1000)

        # Mesure Optimisée
        t0 = time.time()
        row = session.execute(optimized_query).one()
        total_opt = row.total_revenue if row else 0
        t1 = time.time()
        opt_times.append((t1 - t0) * 1000)

        if i == 0:
            print(f"   ℹ️ Check de cohérence : Raw Sum=${total_raw:.2f} vs Counter=${total_opt/100:.2f}")

    # --- RÉSULTATS ---
    print("\n" + "="*60)
    print("📊 RÉSULTATS COMPARATIFS (Latence de requête)")
    print("="*60)

    avg_raw = np.mean(raw_times)
    avg_opt = np.mean(opt_times)

    print("1️⃣  LECTURE SÉRIE TEMPORELLE BRUTE (Raw Data)")
    print("    Requête : SELECT * ... (N lignes)")
    print(f"    Latence Moyenne : {avg_raw:.2f} ms")
    print("    Impact : Augmente linéairement avec le volume de données.")

    print("\n2️⃣  ACCÈS TABLE SECONDAIRE (Pre-computed View)")
    print("    Requête : SELECT total ... (1 ligne)")
    print(f"    Latence Moyenne : {avg_opt:.2f} ms")
    print("    Impact : Constant (O(1)), quel que soit le volume.")

    if avg_opt > 0:
        gain = avg_raw / avg_opt
        print(f"\n🚀 GAIN DE PERFORMANCE : {gain:.1f}x plus rapide")
    print("="*60)

if __name__ == "__main__":
    run_benchmark()
    cluster.shutdown()