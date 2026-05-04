import json
from datetime import datetime
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from pymongo import MongoClient
from pymongo.errors import BulkWriteError, ConnectionFailure
import argparse
import time

# --- Arguments ---
parser = argparse.ArgumentParser()
parser.add_argument(
    "--max_messages",
    default=None,
    help="Number of messages to consume (int), 'max' for all, or None for streaming"
)
parser.add_argument(
    "--batch_size",
    type=int,
    default=1000,
    help="MongoDB batch size"
)
args = parser.parse_args()

MAX_MESSAGES = args.max_messages
BATCH_SIZE = args.batch_size

if MAX_MESSAGES is not None and MAX_MESSAGES != "max":
    try:
        MAX_MESSAGES = int(MAX_MESSAGES)
    except ValueError:
        print("❌ --max_messages must be an integer, 'max', or None")
        exit(1)

# --- Config ---
BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9094", "localhost:9096"]
TOPIC = "taxi.raw"
GROUP_ID = "mongodb"

# Connect to mongos (sharded cluster router)
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "taxi_db"
COLLECTION_NAME = "taxi_events"

print("🔹 Connecting to MongoDB (mongos)...")
try:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    # Test connection
    client.admin.command('ping')
    collection = client[DB_NAME][COLLECTION_NAME]
    print(f"✅ Connected to {DB_NAME}.{COLLECTION_NAME} via mongos")
except ConnectionFailure:
    print("❌ MongoDB connection failed")
    exit(1)
except Exception as e:
    print(f"❌ MongoDB connection error: {e}")
    exit(1)

print("🔹 Connecting to Kafka...")
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode()),
    consumer_timeout_ms=10000,
    # Add retry configuration
    request_timeout_ms=30000,
    max_poll_interval_ms=300000,  # 5 minutes
    max_poll_records=1000
)
print(f"✅ Connected to Kafka topic '{TOPIC}'")

count = 0
batch_docs = []

BOROUGH_MAP = {
    "Manhattan": 1,
    "Brooklyn": 2,
    "Queens": 3,
    "Bronx": 4,
    "Staten Island": 5,
    "EWR": 6
}

mode = "streaming" if MAX_MESSAGES is None else f"{MAX_MESSAGES} messages"
print(f"🔹 Consumer started in mode: {mode}")

try:
    while True:
        got_message = False
        
        for msg in consumer:
            got_message = True
            count += 1

            try:
                event = msg.value
                
                # Validate required fields
                required_fields = ["pickup_datetime", "dropoff_datetime", "trip_id", "pickup_location"]
                missing_fields = [f for f in required_fields if f not in event]
                if missing_fields:
                    print(f"⚠️ Skipping message {count}: missing fields {missing_fields}")
                    continue

                # --- Enrichment with Error Handling ---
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

                # --- Flush batch with Error Handling ---
                if count % BATCH_SIZE == 0:
                    try:
                        collection.insert_many(batch_docs)
                        batch_docs = []
                        print(f"🧱 Flushed {count} messages to MongoDB")
                    except BulkWriteError as e:
                        print(f"❌ Batch insert failed: {e.details}")
                        # Log failed batch for later processing
                        batch_docs = []  # Clear to avoid reprocessing
                    except Exception as e:
                        print(f"❌ Unexpected batch error: {e}")
                        batch_docs = []  # Clear to avoid reprocessing

            except json.JSONDecodeError as e:
                print(f"❌ JSON parsing error in message {count}: {e}")
                continue
            except ValueError as e:
                print(f"❌ Data validation error in message {count}: {e}")
                continue
            except KeyError as e:
                print(f"❌ Missing key error in message {count}: {e}")
                continue
            except Exception as e:
                print(f"❌ Unexpected error processing message {count}: {e}")
                continue

            # --- Stop condition ---
            if MAX_MESSAGES and MAX_MESSAGES != "max" and count >= MAX_MESSAGES:
                break

        # Flush remaining docs after loop or timeout
        if len(batch_docs) > 0:
            try:
                collection.insert_many(batch_docs)
                batch_docs = []
            except Exception as e:
                print(f"❌ Error flushing remaining batch: {e}")

        # Stop logic for "max" or specific count
        if MAX_MESSAGES:
            if MAX_MESSAGES != "max" and count >= MAX_MESSAGES:
                break
            elif MAX_MESSAGES == "max" and not got_message:
                break

        # Streaming mode: sleep if no messages
        if not got_message and MAX_MESSAGES is None:
            time.sleep(0.1)

except KeyboardInterrupt:
    print("\n🛑 Stop signal received.")
except Exception as e:
    print(f"❌ Consumer error: {e}")
finally:
    consumer.close()
    client.close()
    print(f"✅ Consumer closed. Total messages processed: {count}")