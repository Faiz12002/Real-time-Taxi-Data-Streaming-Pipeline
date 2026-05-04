import json
import argparse
import time
import csv
from datetime import datetime
from kafka import KafkaConsumer
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, BatchType
from cassandra import ConsistencyLevel
from cassandra.policies import RoundRobinPolicy

# ---------------- ARGS ----------------
parser = argparse.ArgumentParser()
parser.add_argument("--max_messages", default=None)
parser.add_argument("--batch_size", type=int, default=50) # Increased default for mass ingestion
args = parser.parse_args()

MAX_MESSAGES = int(args.max_messages) if args.max_messages and args.max_messages != "max" else None
BATCH_SIZE = args.batch_size

# ---------------- CONFIG ----------------
BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9094", "localhost:9096"]
TOPIC = "taxi.raw"
GROUP_ID = "cassandra_bench_group"
CASSANDRA_HOSTS = ["127.0.0.1"]
METRICS_FILE = "Tests/cassandra_ingestion_metrics.csv"

# ---------------- SETUP CASSANDRA ----------------
print(f"🔹 Connecting to Cassandra (Batch Size: {BATCH_SIZE})...")
cluster = Cluster(CASSANDRA_HOSTS, load_balancing_policy=RoundRobinPolicy())
session = cluster.connect("taxi")
CL = ConsistencyLevel.ONE # ONE is fastest for mass ingestion tests

# Prepared Statements
insert_stmt = session.prepare("""
    INSERT INTO trips_by_borough_hour (
        pickup_borough, pickup_hour, pickup_datetime, trip_id,
        dropoff_datetime, passenger_count, trip_distance,
        fare_amount, speed_kmh, fare_per_km,
        pickup_zone, dropoff_zone
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""")

revenue_update_stmt = session.prepare("""
    UPDATE trips_revenue_by_borough_hour
    SET total_revenue = total_revenue + ?
    WHERE pickup_hour = ? AND pickup_borough = ?
""")

top_zones_update_stmt = session.prepare("""
    UPDATE trips_top_zones_global
    SET trip_count = trip_count + 1
    WHERE pickup_hour = ? AND pickup_borough = ?
""")

passenger_update_stmt = session.prepare("""
    UPDATE trips_passenger_distribution
    SET trip_count = trip_count + 1
    WHERE passenger_count = ?
""")

# ---------------- METRICS INIT ----------------
csv_file = open(METRICS_FILE, "w", newline="")
writer = csv.writer(csv_file)
# timestamp: Time of recording
# throughput: Cumulative events processed per second
# db_latency: Time taken for the session.execute() call (in seconds)
writer.writerow(["timestamp", "total_processed", "batch_size", "db_write_latency", "throughput"])

# ---------------- KAFKA CONSUMER ----------------
print("🔹 Connecting to Kafka...")
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode())
)

# ---------------- MAIN LOOP ----------------
reg_batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=CL)
counter_batch = BatchStatement(batch_type=BatchType.COUNTER, consistency_level=CL)

count = 0
global_start_time = time.time()

print(f"🚀 Starting Mass Ingestion Test...")

try:
    for msg in consumer:
        count += 1
        data = msg.value

        try:
            # Parsing (Simplified for speed)
            pickup_dt = datetime.strptime(data["pickup_datetime"], "%Y-%m-%d %H:%M:%S")
            dropoff_dt = datetime.strptime(data["dropoff_datetime"], "%Y-%m-%d %H:%M:%S")
            pickup_hour = pickup_dt.strftime("%Y-%m-%d %H")
            pickup_borough = data["pickup_location"]["pickup_borough"]
            fare_cents = int(round(float(data.get("fare_amount", 0)) * 100))
            p_count = int(data.get("passenger_count", 0))

            # Add to batches
            reg_batch.add(insert_stmt, (
                pickup_borough, pickup_hour, pickup_dt, int(data["trip_id"]),
                dropoff_dt, p_count, float(data.get("trip_distance", 0)),
                float(data.get("fare_amount", 0)), float(data.get("speed_kmh", 0)),
                float(data.get("fare_per_km", 0)),
                data["pickup_location"].get("pickup_zone", "UNK"),
                data["dropoff_location"].get("dropoff_zone", "UNK")
            ))

            counter_batch.add(revenue_update_stmt, (fare_cents, pickup_hour, pickup_borough))
            counter_batch.add(top_zones_update_stmt, (pickup_hour, pickup_borough))
            counter_batch.add(passenger_update_stmt, (p_count,))

            # --- FLUSH ---
            if count % BATCH_SIZE == 0:
                # 1. Measure DB Write Time
                write_start = time.time()
                session.execute(reg_batch)
                session.execute(counter_batch)
                write_end = time.time()
                db_latency = write_end - write_start

                # 2. Measure Throughput
                total_elapsed = time.time() - global_start_time
                throughput = count / total_elapsed if total_elapsed > 0 else 0

                # 3. Log
                writer.writerow([time.time(), count, BATCH_SIZE, db_latency, throughput])

                # Console feedback every 1000 docs
                if count % 1000 == 0:
                    print(f"📊 {count} processed | DB Latency: {db_latency:.3f}s | Speed: {throughput:.0f} events/s")

                # Reset batches
                reg_batch.clear()
                counter_batch.clear()

        except Exception as e:
            print(f"Error processing: {e}")

        if MAX_MESSAGES and count >= MAX_MESSAGES:
            break

except KeyboardInterrupt:
    print("\n🛑 Interrupted.")
finally:
    csv_file.close()
    consumer.close()
    cluster.shutdown()
    print(f"✅ Test Complete. Metrics saved to {METRICS_FILE}")