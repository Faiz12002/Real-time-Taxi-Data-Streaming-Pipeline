import json
import csv
import time
from datetime import datetime
from kafka import KafkaConsumer
from pymongo import MongoClient
import argparse

# --- Arguments ---
parser = argparse.ArgumentParser()
parser.add_argument("--max_messages", default=None)
parser.add_argument("--batch_size", type=int, default=1000)
args = parser.parse_args()

MAX_MESSAGES = int(args.max_messages) if args.max_messages and args.max_messages != "max" else None
BATCH_SIZE = args.batch_size

# --- Config ---
BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9094", "localhost:9096"]
TOPIC = "taxi.raw"
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "taxi_db"
COLLECTION_NAME = "taxi_events"

client = MongoClient(MONGO_URI)
collection = client[DB_NAME][COLLECTION_NAME]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="taxi-stress-test",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode())
)

print(f"🔹 Consumer ready. Batch Size: {BATCH_SIZE}")

# --- Metrics Setup ---
csv_file = open("Tests/mongo_metrics.csv", "w", newline="")
writer = csv.writer(csv_file)
# "db_write_latency": Time to actually insert into Mongo (Burst speed)
# "e2e_throughput": Real pipeline speed (Events per second)
writer.writerow(["timestamp", "total_processed", "batch_size", "db_write_latency", "e2e_throughput"])

count = 0
batch_docs = []
BOROUGH_MAP = {"Manhattan": 1, "Brooklyn": 2, "Queens": 3, "Bronx": 4, "Staten Island": 5, "EWR": 6}

# --- ⏱️ GLOBAL TIMER START ---
global_start_time = time.time()

try:
    for msg in consumer:
        event = msg.value
        count += 1

        # --- Enrichment ---
        pickup_time = datetime.strptime(event["pickup_datetime"], "%Y-%m-%d %H:%M:%S")
        dropoff_time = datetime.strptime(event["dropoff_datetime"], "%Y-%m-%d %H:%M:%S")
        duration_hours = max((dropoff_time - pickup_time).total_seconds() / 3600, 0.001)
        distance = event.get("trip_distance", 0)
        fare = event.get("fare_amount", 0)
        speed_kmh = round(distance / duration_hours, 2)
        fare_per_km = round(fare / max(distance, 0.001), 2)

        doc = {
            "trip_id": event["trip_id"],
            "pickup_datetime": pickup_time,
            "dropoff_datetime": dropoff_time,
            "pickup_location": event["pickup_location"],
            "dropoff_location": event["dropoff_location"],
            "metrics": {
                "trip_distance": distance,
                "fare_amount": fare,
                "speed_kmh": speed_kmh,
                "fare_per_km": fare_per_km
            },
            "metadata": {
                "passenger_count": event.get("passenger_count", 0),
                "pickup_borough": event["pickup_location"]["pickup_borough"],
                "pickup_borough_id": BOROUGH_MAP.get(
                    event["pickup_location"]["pickup_borough"], 0
                )
            }
        }
        batch_docs.append(doc)

        # --- Flush Batch ---
        if len(batch_docs) >= BATCH_SIZE:
            # 1. Measure DB Write Time (Latency)
            write_start = time.time()
            collection.insert_many(batch_docs)
            write_end = time.time()
            db_latency = write_end - write_start

            # 2. Measure Total Pipeline Speed (Throughput)
            total_elapsed = time.time() - global_start_time
            # Avoid division by zero
            if total_elapsed == 0:
                total_elapsed = 0.001

            real_throughput = count / total_elapsed

            print(f"🚀 Batch: {len(batch_docs)} | DB Latency: {db_latency:.4f}s | Real Speed: {real_throughput:.0f} docs/s | Total: {count}")
            writer.writerow([time.time(), count, len(batch_docs), db_latency, real_throughput])

            batch_docs = []

        if MAX_MESSAGES and count >= MAX_MESSAGES:
            break

except KeyboardInterrupt:
    print("Stopping...")
finally:
    csv_file.close()
    consumer.close()
    client.close()
    print(f"✅ Test Finished. Total processed: {count}")