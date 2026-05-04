import argparse
import subprocess
import sys
import time
import os
import signal
from datetime import datetime

# ---------------- CONFIG ----------------
PRODUCER_SCRIPT = "pipeline/newproducer.py"
CONSUMER_SCRIPT = "pipeline/newconsumercassandra.py"

PYTHON_EXEC = sys.executable  # utilise le même python que pipeline
DEFAULT_BATCH_SIZE = 5  # souvent plus petit pour Cassandra

# ---------------- ARGS ----------------
parser = argparse.ArgumentParser(
    description="Kafka → Cassandra pipeline"
)

parser.add_argument(
    "--max_messages",
    default=None,
    help="Nombre de messages (int), 'max' pour tout envoyer, ou None = streaming temps réel"
)

parser.add_argument(
    "--batch_size",
    type=int,
    default=DEFAULT_BATCH_SIZE,
    help="Batch size Cassandra"
)

parser.add_argument(
    "--producer_script",
    default=PRODUCER_SCRIPT,
    help="Chemin vers le script producer"
)

parser.add_argument(
    "--consumer_script",
    default=CONSUMER_SCRIPT,
    help="Chemin vers le script consumer"
)

parser.add_argument(
    "--delay",
    type=float,
    default=1.5,
    help="Delay in seconds before starting producer (to let consumer connect)"
)

args = parser.parse_args()

# ---------------- CHECK SCRIPTS ----------------
if not os.path.exists(args.producer_script):
    print(f"❌ Producer script introuvable: {args.producer_script}")
    sys.exit(1)
if not os.path.exists(args.consumer_script):
    print(f"❌ Consumer script introuvable: {args.consumer_script}")
    sys.exit(1)

# ---------------- NORMALIZE max_messages ----------------
producer_args = []
consumer_args = []

if args.max_messages is None:
    print(f"🟢 Mode streaming temps réel (illimité) - {datetime.now().strftime('%H:%M:%S')}")
elif args.max_messages == "max":
    print(f"🟡 Mode MAX : envoyer tout le dataset puis arrêter - {datetime.now().strftime('%H:%M:%S')}")
    producer_args += ["--max_messages", "max"]
    consumer_args += ["--max_messages", "max"]
else:
    try:
        max_n = int(args.max_messages)
        print(f"🟠 Mode TEST : max_messages={max_n} - {datetime.now().strftime('%H:%M:%S')}")
        producer_args += ["--max_messages", str(max_n)]
        consumer_args += ["--max_messages", str(max_n)]
    except ValueError:
        print("❌ --max_messages doit être un entier, 'max', ou vide")
        sys.exit(1)

# Batch size côté Cassandra
consumer_args += ["--batch_size", str(args.batch_size)]

# ---------------- RUN CONSUMER ----------------
print(f"\n📥 Lancement du CONSUMER Cassandra... - {datetime.now().strftime('%H:%M:%S')}")
consumer_cmd = [PYTHON_EXEC, "-u", args.consumer_script] + consumer_args
print("CMD:", " ".join(consumer_cmd))

try:
    consumer_proc = subprocess.Popen(consumer_cmd)
    print(f"✅ Consumer démarré (PID: {consumer_proc.pid})")
except Exception as e:
    print(f"❌ Impossible de démarrer le consumer: {e}")
    sys.exit(1)

# ---------------- RUN PRODUCER ----------------
print(f"⏰ Attente {args.delay}s pour que le consumer se connecte...")
time.sleep(args.delay)

print(f"\n🚀 Lancement du PRODUCER Kafka... - {datetime.now().strftime('%H:%M:%S')}")
producer_cmd = [PYTHON_EXEC, "-u", args.producer_script] + producer_args
print("CMD:", " ".join(producer_cmd))

try:
    producer_proc = subprocess.Popen(producer_cmd)
    print(f"✅ Producer démarré (PID: {producer_proc.pid})")
except Exception as e:
    print(f"❌ Impossible de démarrer le producer: {e}")
    consumer_proc.terminate()
    sys.exit(1)

# ---------------- SIGNAL HANDLING ----------------
def signal_handler(signum, frame):
    print(f"\n\n⚠️  Signal {signum} reçu - Arrêt des processus...")
    try:
        producer_proc.terminate()
        consumer_proc.terminate()

        # Wait a bit for graceful shutdown
        try:
            producer_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            producer_proc.kill()

        try:
            consumer_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            consumer_proc.kill()

        print("✅ Processus arrêtés proprement")
    except Exception as e:
        print(f"❌ Erreur lors de l'arrêt des processus: {e}")
    finally:
        sys.exit(0)

# Register signal handlers
signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

# ---------------- MONITOR PROCESSES ----------------
try:
    # Wait for both processes to complete
    producer_returncode = producer_proc.wait()
    print(f"🟢 Producer terminé (code: {producer_returncode}) - {datetime.now().strftime('%H:%M:%S')}")

    print("⏳ Waiting for Consumer to finish processing the backlog...")

    # We remove the timeout. The consumer script has its own internal
    # timeout (consumer_timeout_ms) so it will exit naturally when empty.
    consumer_returncode = consumer_proc.wait()

    print(f"🟢 Consumer terminé (code: {consumer_returncode}) - {datetime.now().strftime('%H:%M:%S')}")
    # # Consumer might still be running (in streaming mode) - give it time to finish
    # try:
    #     consumer_returncode = consumer_proc.wait(timeout=10)  # Wait up to 10 seconds
    #     print(f"🟢 Consumer terminé (code: {consumer_returncode}) - {datetime.now().strftime('%H:%M:%S')}")
    # except subprocess.TimeoutExpired:
    #     print("⏰ Consumer ne s'est pas arrêté automatiquement - terminaison...")
    #     consumer_proc.terminate()
    #     try:
    #         consumer_proc.wait(timeout=5)
    #     except subprocess.TimeoutExpired:
    #         consumer_proc.kill()
    #         print("💥 Consumer tué")
    #     print("✅ Consumer terminé")

except KeyboardInterrupt:
    print("\n\n⛔ Interruption utilisateur")
    signal_handler(signal.SIGINT, None)
except Exception as e:
    print(f"❌ Erreur dans le pipeline: {e}")
    # Try to clean up
    try:
        producer_proc.terminate()
        consumer_proc.terminate()
    except:
        pass
    sys.exit(1)

# ---------------- CHECK EXIT CODES ----------------
print("\n📊 Résultats:")
if producer_returncode != 0:
    print(f"❌ Producer terminé avec code {producer_returncode}")
else:
    print(f"✅ Producer terminé avec succès")

if consumer_proc.returncode is not None and consumer_proc.returncode != 0:
    print(f"❌ Consumer terminé avec code {consumer_proc.returncode}")
else:
    print(f"✅ Consumer terminé avec succès")

print(f"\n✅ Pipeline Cassandra terminé proprement - {datetime.now().strftime('%H:%M:%S')}")