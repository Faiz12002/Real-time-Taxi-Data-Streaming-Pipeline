import argparse
import subprocess
import sys
import time
import os
import signal
from datetime import datetime

# ---------------- CONFIG ----------------
PRODUCER_SCRIPT = "pipeline/newproducer.py"
MONGO_CONSUMER_SCRIPT = "pipeline/newconsumermongo.py"
CASSANDRA_CONSUMER_SCRIPT = "pipeline/newconsumercassandra.py"

PYTHON_EXEC = sys.executable  # utilise le même python que pipeline
DEFAULT_MONGO_BATCH_SIZE = 1000
DEFAULT_CASSANDRA_BATCH_SIZE = 25

# ---------------- ARGS ----------------
parser = argparse.ArgumentParser(
    description="Kafka → MongoDB + Cassandra dual pipeline"
)

parser.add_argument(
    "--max_messages",
    default=None,
    help="Nombre de messages (int), 'max' pour tout envoyer, ou None = streaming temps réel"
)

parser.add_argument(
    "--mongo_batch_size",
    type=int,
    default=DEFAULT_MONGO_BATCH_SIZE,
    help="Batch size MongoDB"
)

parser.add_argument(
    "--cassandra_batch_size",
    type=int,
    default=DEFAULT_CASSANDRA_BATCH_SIZE,
    help="Batch size Cassandra"
)

parser.add_argument(
    "--producer_script",
    default=PRODUCER_SCRIPT,
    help="Chemin vers le script producer"
)

parser.add_argument(
    "--mongo_consumer_script",
    default=MONGO_CONSUMER_SCRIPT,
    help="Chemin vers le script consumer MongoDB"
)

parser.add_argument(
    "--cassandra_consumer_script",
    default=CASSANDRA_CONSUMER_SCRIPT,
    help="Chemin vers le script consumer Cassandra"
)

parser.add_argument(
    "--delay",
    type=float,
    default=2.0,
    help="Delay in seconds before starting producer (to let both consumers connect)"
)

args = parser.parse_args()

# ---------------- CHECK SCRIPTS ----------------
for script_path, script_name in [
    (args.producer_script, "Producer"),
    (args.mongo_consumer_script, "MongoDB Consumer"),
    (args.cassandra_consumer_script, "Cassandra Consumer")
]:
    if not os.path.exists(script_path):
        print(f"❌ {script_name} script introuvable: {script_path}")
        sys.exit(1)

# ---------------- NORMALIZE max_messages ----------------
producer_args = []
mongo_consumer_args = []
cassandra_consumer_args = []

if args.max_messages is None:
    print(f"🟢 Mode streaming temps réel (illimité) - {datetime.now().strftime('%H:%M:%S')}")
elif args.max_messages == "max":
    print(f"🟡 Mode MAX : envoyer tout le dataset puis arrêter - {datetime.now().strftime('%H:%M:%S')}")
    producer_args += ["--max_messages", "max"]
    mongo_consumer_args += ["--max_messages", "max"]
    cassandra_consumer_args += ["--max_messages", "max"]
else:
    try:
        max_n = int(args.max_messages)
        print(f"🟠 Mode TEST : max_messages={max_n} - {datetime.now().strftime('%H:%M:%S')}")
        producer_args += ["--max_messages", str(max_n)]
        mongo_consumer_args += ["--max_messages", str(max_n)]
        cassandra_consumer_args += ["--max_messages", str(max_n)]
    except ValueError:
        print("❌ --max_messages doit être un entier, 'max', ou vide")
        sys.exit(1)

# Batch sizes
mongo_consumer_args += ["--batch_size", str(args.mongo_batch_size)]
cassandra_consumer_args += ["--batch_size", str(args.cassandra_batch_size)]


# ---------------- RUN CONSUMERS ----------------
print(f"\n📥 Lancement des CONSUMERS MongoDB et Cassandra... - {datetime.now().strftime('%H:%M:%S')}")

# MongoDB Consumer
mongo_consumer_cmd = [PYTHON_EXEC, "-u", args.mongo_consumer_script] + mongo_consumer_args
print("MongoDB CMD:", " ".join(mongo_consumer_cmd))
mongo_consumer_proc = subprocess.Popen(mongo_consumer_cmd)

# Cassandra Consumer
cassandra_consumer_cmd = [PYTHON_EXEC, "-u", args.cassandra_consumer_script] + cassandra_consumer_args
print("Cassandra CMD:", " ".join(cassandra_consumer_cmd))
cassandra_consumer_proc = subprocess.Popen(cassandra_consumer_cmd)

print(f"✅ MongoDB Consumer démarré (PID: {mongo_consumer_proc.pid})")
print(f"✅ Cassandra Consumer démarré (PID: {cassandra_consumer_proc.pid})")

# ---------------- RUN PRODUCER ----------------
print(f"⏰ Attente {args.delay}s pour que les consumers se connectent...")
time.sleep(args.delay)

print(f"\n🚀 Lancement du PRODUCER Kafka... - {datetime.now().strftime('%H:%M:%S')}")
producer_cmd = [PYTHON_EXEC, "-u", args.producer_script] + producer_args
print("Producer CMD:", " ".join(producer_cmd))

try:
    producer_proc = subprocess.Popen(producer_cmd)
    print(f"✅ Producer démarré (PID: {producer_proc.pid})")
except Exception as e:
    print(f"❌ Impossible de démarrer le producer: {e}")
    mongo_consumer_proc.terminate()
    cassandra_consumer_proc.terminate()
    sys.exit(1)

# ---------------- SIGNAL HANDLING ----------------
def signal_handler(signum, frame):
    print(f"\n\n⚠️  Signal {signum} reçu - Arrêt de tous les processus...")
    try:
        # Terminate all processes
        producer_proc.terminate()
        mongo_consumer_proc.terminate()
        cassandra_consumer_proc.terminate()

        # Wait for graceful shutdown with timeout
        try:
            producer_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            producer_proc.kill()

        try:
            mongo_consumer_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            mongo_consumer_proc.kill()

        try:
            cassandra_consumer_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cassandra_consumer_proc.kill()

        print("✅ Tous les processus arrêtés proprement")
    except Exception as e:
        print(f"❌ Erreur lors de l'arrêt des processus: {e}")
    finally:
        sys.exit(0)

# Register signal handlers
signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

# ---------------- MONITOR PROCESSES ----------------
try:
    # Wait for producer to complete first (since it has a finite number of messages)
    producer_returncode = producer_proc.wait()
    print(f"🟢 Producer terminé (code: {producer_returncode}) - {datetime.now().strftime('%H:%M:%S')}")

    # Now wait for both consumers to finish processing
    print("⏳ Attente que les consumers traitent tous les messages...")

    # Wait for MongoDB consumer
    try:
        mongo_returncode = mongo_consumer_proc.wait(timeout=15)  # Wait up to 15 seconds
        print(f"🟢 MongoDB Consumer terminé (code: {mongo_returncode}) - {datetime.now().strftime('%H:%M:%S')}")
    except subprocess.TimeoutExpired:
        print("⏰ MongoDB Consumer ne s'est pas arrêté automatiquement - terminaison...")
        mongo_consumer_proc.terminate()
        try:
            mongo_consumer_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            mongo_consumer_proc.kill()
            print("💥 MongoDB Consumer tué")
        print("✅ MongoDB Consumer terminé")

    # Wait for Cassandra consumer
    try:
        cassandra_returncode = cassandra_consumer_proc.wait(timeout=15)  # Wait up to 15 seconds
        print(f"🟢 Cassandra Consumer terminé (code: {cassandra_returncode}) - {datetime.now().strftime('%H:%M:%S')}")
    except subprocess.TimeoutExpired:
        print("⏰ Cassandra Consumer ne s'est pas arrêté automatiquement - terminaison...")
        cassandra_consumer_proc.terminate()
        try:
            cassandra_consumer_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cassandra_consumer_proc.kill()
            print("💥 Cassandra Consumer tué")
        print("✅ Cassandra Consumer terminé")

except KeyboardInterrupt:
    print("\n\n⛔ Interruption utilisateur")
    signal_handler(signal.SIGINT, None)
except Exception as e:
    print(f"❌ Erreur dans le pipeline: {e}")
    # Try to clean up
    try:
        producer_proc.terminate()
        mongo_consumer_proc.terminate()
        cassandra_consumer_proc.terminate()
    except:
        pass
    sys.exit(1)

# ---------------- CHECK EXIT CODES ----------------
print("\n📊 Résultats:")
if producer_returncode != 0:
    print(f"❌ Producer terminé avec code {producer_returncode}")
else:
    print(f"✅ Producer terminé avec succès")

if mongo_consumer_proc.returncode is not None and mongo_consumer_proc.returncode != 0:
    print(f"❌ MongoDB Consumer terminé avec code {mongo_consumer_proc.returncode}")
else:
    print(f"✅ MongoDB Consumer terminé avec succès")

if cassandra_consumer_proc.returncode is not None and cassandra_consumer_proc.returncode != 0:
    print(f"❌ Cassandra Consumer terminé avec code {cassandra_consumer_proc.returncode}")
else:
    print(f"✅ Cassandra Consumer terminé avec succès")

print(f"\n✅ Pipeline dual MongoDB + Cassandra terminé proprement - {datetime.now().strftime('%H:%M:%S')}")