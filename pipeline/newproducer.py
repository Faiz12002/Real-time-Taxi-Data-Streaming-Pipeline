import json
import time
import argparse
import signal
import sys
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError
from kafka.producer.future import FutureRecordMetadata

# ---------------- CONFIG ----------------
BOOTSTRAP_SERVERS = ["localhost:9092", "localhost:9094", "localhost:9096"]  # match your compose ports
TOPIC = "taxi.raw"
PARTITIONS = 6
REPLICATION_FACTOR = 1
DATA_FILE = "data/taxi_data.jsonl"  # Updated to JSONL
DELAY_BETWEEN_MESSAGES = 0  # seconds between messages

# ---------------- ARGUMENTS ----------------
parser = argparse.ArgumentParser()
parser.add_argument(
    "--max_messages",
    default=None,
    help="Number of messages to send (int), 'max' to send all, or None for continuous streaming"
)
parser.add_argument(
    "--delay",
    type=float,
    default=DELAY_BETWEEN_MESSAGES,
    help="Delay between messages in seconds"
)
args = parser.parse_args()

MAX_MESSAGES = args.max_messages
DELAY_BETWEEN_MESSAGES = args.delay

if MAX_MESSAGES is not None and MAX_MESSAGES != "max":
    try:
        MAX_MESSAGES = int(MAX_MESSAGES)
    except ValueError:
        print("❌ --max_messages must be an integer, 'max', or empty")
        sys.exit(1)

# ---------------- CREATION TOPIC ----------------
try:
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
    admin.create_topics([NewTopic(TOPIC, num_partitions=PARTITIONS, replication_factor=REPLICATION_FACTOR)])
    admin.close()
    print(f"✅ Topic '{TOPIC}' créé avec {PARTITIONS} partitions et RF={REPLICATION_FACTOR}")
except KafkaError as e:
    if "TopicAlreadyExistsError" in str(e):
        print(f"⚠️ Topic '{TOPIC}' existe déjà, on continue...")
    else:
        print("❌ Erreur Kafka:", e)
        exit(1)

# ---------------- PRODUCER (Enhanced) ----------------
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda k: str(k).encode(),
    value_serializer=lambda v: json.dumps(v).encode(),
    retries=5,
    linger_ms=10,
    acks='all',
    # Add batch configuration for better performance
    batch_size=16384,  # 16KB batch
    max_request_size=1048576,  # 1MB max request
    request_timeout_ms=30000,
    max_block_ms=60000  # Wait up to 60 seconds for buffer space
)

# Graceful shutdown flag
running = True
send_errors = 0
send_successes = 0

def shutdown_handler(signum, frame):
    global running
    print(f"\n🛑 Shutdown signal received, closing producer... (sent: {send_successes}, errors: {send_errors})")
    running = False

signal.signal(signal.SIGINT, shutdown_handler)
signal.signal(signal.SIGTERM, shutdown_handler)

# ---------------- LOAD DATA (STREAMING JSONL) ----------------
def load_jsonl_generator(filename):
    """Generator that yields one JSON object at a time from a JSONL file"""
    try:
        with open(filename, 'r') as f:
            for line_num, line in enumerate(f, 1):
                line = line.strip()
                if not line:  # Skip empty lines
                    continue
                try:
                    yield json.loads(line)
                except json.JSONDecodeError as e:
                    print(f"⚠️ Line {line_num} is invalid JSON: {e}")
                    continue  # Skip bad lines
    except FileNotFoundError:
        print(f"❌ File {filename} not found")
        sys.exit(1)

# Use the generator instead of loading everything into memory
data_generator = load_jsonl_generator(DATA_FILE)
print("✅ JSONL file ready for streaming")

# ---------------- SEND MESSAGES (Enhanced) ----------------
print(f"🚕 Sending messages to topic '{TOPIC}'...")

count = 0

def on_send_success(record_metadata):
    global send_successes
    send_successes += 1
    # Only print for debugging - remove in production
    # print("🟢SUCCESS SENDING MESSAGE")
    # print(record_metadata)

def on_send_error(excp):
    global send_errors
    send_errors += 1
    print(f"❌ Error sending message: {excp}")

try:
    print(f"🚀 Starting to send messages (delay: {DELAY_BETWEEN_MESSAGES}s)...")

    while running:
        for record in data_generator:  # Stream from file instead of loading all
            if not running:
                break

            # Validate record before sending
            if not isinstance(record, dict):
                print(f"⚠️ Skipping non-dict record: {type(record)}")
                continue

            key = record.get("pickup_location", {}).get("pickup_borough", "unknown")

            try:
                future = producer.send(TOPIC, key=key, value=record)
                future.add_callback(on_send_success)
                future.add_errback(on_send_error)
                count += 1

                if MAX_MESSAGES and MAX_MESSAGES != "max" and count >= MAX_MESSAGES:
                    running = False
                    break

                # Throttle sending rate
                time.sleep(DELAY_BETWEEN_MESSAGES)

            except BufferError:
                print("⚠️ Producer buffer full, waiting...")
                producer.flush()
                # Retry sending this message
                future = producer.send(TOPIC, key=key, value=record)
                future.add_callback(on_send_success)
                future.add_errback(on_send_error)
                count += 1

                if MAX_MESSAGES and MAX_MESSAGES != "max" and count >= MAX_MESSAGES:
                    running = False
                    break

                time.sleep(DELAY_BETWEEN_MESSAGES)

        if MAX_MESSAGES == "max":
            break

        # Print progress every 1000 messages
        if count % 1000 == 0:
            print(f"📊 Progress: {count} messages sent")

finally:
    print(f"\n⏳ Flushing remaining messages...")
    producer.flush()
    print(f"🔒 Closing producer...")
    producer.close()
    print(f"✅ {count} messages sent. Producer closed. Success: {send_successes}, Errors: {send_errors}")