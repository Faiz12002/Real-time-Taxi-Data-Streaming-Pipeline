import json
import argparse
import time
from datetime import datetime
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, BatchType
from cassandra import ConsistencyLevel
from cassandra.policies import RoundRobinPolicy
from cassandra import WriteFailure, ReadFailure
from cassandra.connection import ConnectionException

# ---------------- ARGS ----------------
parser = argparse.ArgumentParser()
parser.add_argument(
    "--max_messages",
    default=None,
    help="Number of messages (int), 'max' to consume all, or None for continuous streaming"
)
parser.add_argument(
    "--batch_size",
    type=int,
    default=25,
    help="Cassandra Batch size"
)
args = parser.parse_args()

MAX_MESSAGES = args.max_messages
BATCH_SIZE = args.batch_size

# Normalize max_messages
if MAX_MESSAGES is not None and MAX_MESSAGES != "max":
    try:
        MAX_MESSAGES = int(MAX_MESSAGES)
    except ValueError:
        print("❌ --max_messages must be an integer, 'max', or None")
        exit(1)

# ---------------- CONFIG ----------------
BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "taxi.raw"
GROUP_ID = "cassandra"
CASSANDRA_HOSTS = ["127.0.0.1"]

print("🔹 Connecting to Cassandra...")
# RoundRobinPolicy helps distribute load if you have multiple nodes
cluster = Cluster(CASSANDRA_HOSTS, load_balancing_policy=RoundRobinPolicy())
session = cluster.connect("taxi")

# --- NODE ADAPTIVE CONSISTENCY ---
# If 1 node: QUORUM will fail. We need ONE.
# If >1 node: QUORUM provides data safety.
active_nodes = len(cluster.metadata.all_hosts())
# CL = ConsistencyLevel.QUORUM if active_nodes > 1 else ConsistencyLevel.ONE
CL = ConsistencyLevel.ONE
print(f"✅ Connected to {active_nodes} node(s). Using Consistency: {CL}")

# ---------------- PREPARE STATEMENTS ----------------

# 1. Main Table (Regular Insert)
insert_stmt = session.prepare("""
    INSERT INTO trips_by_borough_hour (
        pickup_borough, pickup_hour, pickup_datetime, trip_id,
        dropoff_datetime, passenger_count, trip_distance,
        fare_amount, speed_kmh, fare_per_km,
        pickup_zone, dropoff_zone
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
""")

# 2. Revenue Counter (Fixed Schema: PK is Hour/Borough)
revenue_update_stmt = session.prepare("""
    UPDATE trips_revenue_by_borough_hour
    SET total_revenue = total_revenue + ?
    WHERE pickup_hour = ? AND pickup_borough = ?
""")

# 3. Top Zones Counter
top_zones_update_stmt = session.prepare("""
    UPDATE trips_top_zones_global
    SET trip_count = trip_count + 1
    WHERE pickup_hour = ? AND pickup_borough = ?
""")

# 4. Passenger Distribution Counter
passenger_update_stmt = session.prepare("""
    UPDATE trips_passenger_distribution
    SET trip_count = trip_count + 1
    WHERE passenger_count = ?
""")

# 5. Abnormal Trips (Regular Insert)
abnormal_insert_stmt = session.prepare("""
    INSERT INTO abnormal_trips (
        pickup_borough, pickup_datetime, trip_id,
        anomaly_type, speed_kmh, trip_distance
    ) VALUES (?, ?, ?, ?, ?, ?)
""")

# ---------------- KAFKA SETUP (Enhanced) ----------------
print("🔹 Connecting to Kafka...")
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode()),
)
print(f"✅ Listening to topic '{TOPIC}'")

# ---------------- BATCH INITIALIZATION ----------------
# We must separate regular inserts from counter updates
reg_batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=CL)
counter_batch = BatchStatement(batch_type=BatchType.COUNTER, consistency_level=CL)

count = 0
mode = "streaming" if MAX_MESSAGES is None else f"{MAX_MESSAGES} messages"
print(f"🔹 Starting consumption in {mode} mode...")

# ---------------- MAIN LOOP (Enhanced) ----------------
try:
    while True:
        got_message = False

        for msg in consumer:
            got_message = True
            count += 1
            
            try:
                # --- Parse Data with Error Handling ---
                data = msg.value
                
                # Validate required fields
                required_fields = ["pickup_datetime", "dropoff_datetime", "trip_id", "pickup_location"]
                missing_fields = [f for f in required_fields if f not in data]
                if missing_fields:
                    print(f"⚠️ Skipping message {count}: missing fields {missing_fields}")
                    continue
                
                pickup_dt = datetime.strptime(data["pickup_datetime"], "%Y-%m-%d %H:%M:%S")
                dropoff_dt = datetime.strptime(data["dropoff_datetime"], "%Y-%m-%d %H:%M:%S")
                pickup_hour = pickup_dt.strftime("%Y-%m-%d %H")
                pickup_borough = data["pickup_location"]["pickup_borough"]

                # --- Handle Counters ---
                fare_amount = float(data.get("fare_amount", 0.0))
                fare_cents = int(round(fare_amount * 100))
                passenger_val = int(data.get("passenger_count", 0))

                # 1. Add Main Data to Regular Batch
                reg_batch.add(insert_stmt, (
                    pickup_borough, pickup_hour, pickup_dt, int(data["trip_id"]),
                    dropoff_dt, passenger_val, float(data.get("trip_distance", 0)),
                    fare_amount, float(data.get("speed_kmh", 0)),
                    float(data.get("fare_per_km", 0)),
                    data["pickup_location"].get("pickup_zone", "UNKNOWN"),
                    data["dropoff_location"].get("dropoff_zone", "UNKNOWN")
                ))

                # 2. Detect Anomalies
                speed = float(data.get("speed_kmh", 0))
                distance = float(data.get("trip_distance", 0))
                if distance <= 0 or speed > 120:
                    atype = "ZERO_DISTANCE" if distance <= 0 else "HIGH_SPEED"
                    reg_batch.add(abnormal_insert_stmt, (
                        pickup_borough, pickup_dt, int(data["trip_id"]),
                        atype, speed, distance
                    ))

                # 3. Add to Counter Batch
                counter_batch.add(revenue_update_stmt, (fare_cents, pickup_hour, pickup_borough))
                counter_batch.add(top_zones_update_stmt, (pickup_hour, pickup_borough))
                counter_batch.add(passenger_update_stmt, (passenger_val,))

                # --- Execute Batches with Error Handling ---
                if count % BATCH_SIZE == 0:
                    try:
                        session.execute(reg_batch)
                        session.execute(counter_batch)
                        reg_batch.clear()
                        counter_batch.clear()
                        print(f"🧱 Flushed {count} messages to Cassandra")
                    except (WriteFailure, ConnectionException) as e:
                        print(f"❌ Batch write failed: {e}")
                        # Log failed batch for later processing
                        # Consider DLQ or retry mechanism
                    except Exception as e:
                        print(f"❌ Unexpected error in batch: {e}")
                        reg_batch.clear()
                        counter_batch.clear()

            except json.JSONDecodeError as e:
                print(f"❌ JSON parsing error in message {count}: {e}")
                continue  # Skip this message
            except ValueError as e:
                print(f"❌ Data validation error in message {count}: {e}")
                continue  # Skip this message
            except KeyError as e:
                print(f"❌ Missing key error in message {count}: {e}")
                continue  # Skip this message
            except Exception as e:
                print(f"❌ Unexpected error processing message {count}: {e}")
                continue  # Skip this message

            # --- Stop Condition ---
            if MAX_MESSAGES and MAX_MESSAGES != "max" and count >= MAX_MESSAGES:
                break

        # Flush remaining data if loop finishes or times out
        if len(reg_batch) > 0:
            try:
                session.execute(reg_batch)
                reg_batch.clear()
            except Exception as e:
                print(f"❌ Error flushing remaining regular batch: {e}")
        if len(counter_batch) > 0:
            try:
                session.execute(counter_batch)
                counter_batch.clear()
            except Exception as e:
                print(f"❌ Error flushing remaining counter batch: {e}")

        # Stop logic for "max" or specific count
        if MAX_MESSAGES:
            if MAX_MESSAGES != "max" and count >= MAX_MESSAGES:
                break
            elif MAX_MESSAGES == "max" and not got_message:
                break

        if not got_message and MAX_MESSAGES is None:
            time.sleep(0.1)

except KeyboardInterrupt:
    print("\n🛑 Stop signal received.")
except Exception as e:
    print(f"❌ Consumer error: {e}")
finally:
    consumer.close()
    cluster.shutdown()
    print(f"✅ Consumer closed. Total messages processed: {count}")