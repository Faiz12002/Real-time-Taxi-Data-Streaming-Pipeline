
"""
Kafka Cluster Docker Compose Generator (Simplified for Testing)
Generates docker-compose.yml and init.bat files for n Kafka brokers with Kafka UI
"""

def generate_docker_compose(num_brokers):
    """Generate docker-compose.yml for n Kafka brokers with Kafka UI"""

    # Start with services section
    compose = "services:\n"

    # Generate quorum voters string (used by all brokers)
    quorum_voters = ",".join([f"{i}@broker{i}:9093" for i in range(1, num_brokers + 1)])

    # Generate each broker
    for i in range(1, num_brokers + 1):
        # Calculate port numbers
        plaintext_port = 9092 if i == 1 else 9092 + (i - 1) * 2
        controller_port = 9093 if i == 1 else 9093 + (i - 1) * 2

        compose += f"""  broker{i}:
    image: apache/kafka:latest
    container_name: broker{i}
    hostname: broker{i}
    ports:
      - "{plaintext_port}:9092"
      - "{controller_port}:9093"
    environment:
      KAFKA_NODE_ID: {i}
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: {quorum_voters}
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:19092,PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://broker{i}:19092,PLAINTEXT://localhost:{plaintext_port}
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: {num_brokers}
      KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS: {num_brokers * 2}
      KAFKA_NUM_PARTITIONS: {num_brokers * 2}
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

"""

    # Generate bootstrap servers list for Kafka UI
    bootstrap_servers = ",".join([f"broker{i}:19092" for i in range(1, num_brokers + 1)])

    # Add Kafka UI service
    compose += f"""  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: {bootstrap_servers}
    depends_on:
"""

    # Add dependencies on all brokers
    for i in range(1, num_brokers + 1):
        compose += f"      - broker{i}\n"

    compose += """
"""

    # Add network configuration
    compose += """networks:
  default:
    name: kafka-net
"""

    return compose


def generate_init_bat(num_brokers):
    """Generate init-kafka.bat for n Kafka brokers with Kafka UI"""

    # Calculate partitions and replication factor
    partitions = num_brokers * 2
    replication_factor = min(num_brokers, 3)

    bat = """@echo off
echo ============================================================
echo Starting Kafka Cluster with {num_brokers} broker(s)
echo ============================================================
echo.

docker-compose -f docker/docker-compose-kafka.yml up -d

echo.
echo Waiting for Kafka brokers to start (60 seconds)...
timeout /t 60 >nul

echo.
echo Creating topic 'taxi.raw'...
docker exec -it broker1 /opt/kafka/bin/kafka-topics.sh --create --topic taxi.raw --bootstrap-server broker1:19092 --partitions {partitions} --replication-factor {replication_factor}

echo.
echo Topic created! Verifying...
docker exec -it broker1 /opt/kafka/bin/kafka-topics.sh --describe --topic taxi.raw --bootstrap-server broker1:19092

echo.
echo ============================================================
echo Kafka Cluster is Ready!
echo ============================================================
echo.
echo Kafka UI: http://localhost:8080
echo   (Wait another 30 seconds if UI shows connection errors)
echo.
echo Broker connections:
""".format(num_brokers=num_brokers, partitions=partitions, replication_factor=replication_factor)

    for i in range(1, num_brokers + 1):
        plaintext_port = 9092 if i == 1 else 9092 + (i - 1) * 2
        bat += f"echo   broker{i}: localhost:{plaintext_port}\n"

    bat += """echo.
echo To stop: docker-compose -f docker-compose-kafka.yml down
echo ============================================================
pause
"""

    return bat


def main():
    print("=" * 60)
    print("Kafka Cluster Generator (Simplified for Testing)")
    print("=" * 60)
    print()

    while True:
        try:
            num_brokers = int(input("Enter the number of Kafka brokers: "))
            if num_brokers < 1:
                print("Error: Need at least 1 broker.")
                continue
            if num_brokers > 10:
                print("Warning: More than 10 brokers for testing is overkill.")
                confirm = input("Continue? (yes/no): ").lower()
                if confirm != 'yes':
                    continue
            break
        except ValueError:
            print("Error: Please enter a valid number.")

    print()
    print(f"Generating configuration for {num_brokers} broker(s)...")

    # Generate files
    docker_compose_content = generate_docker_compose(num_brokers)
    init_bat_content = generate_init_bat(num_brokers)

    # Write files
    with open("docker/docker-compose-kafka.yml", 'w') as f:
        f.write(docker_compose_content)
    print("✓ Generated: docker-compose-kafka.yml")

    with open("init/init-kafka.bat", 'w') as f:
        f.write(init_bat_content)
    print("✓ Generated: init-kafka.bat")

    print()
    print("=" * 60)
    print("Summary:")
    print("=" * 60)
    print(f"Brokers: {num_brokers}")
    print(f"Replication: {min(num_brokers, 3)}")
    print(f"Partitions: {num_brokers * 2}")
    print()
    print("Ports:")
    for i in range(1, num_brokers + 1):
        plaintext_port = 9092 if i == 1 else 9092 + (i - 1) * 2
        print(f"  broker{i}: {plaintext_port}")
    print(f"  Kafka UI: 8080")
    print()
    print("Run: init-kafka.bat")
    print("=" * 60)


if __name__ == "__main__":
    main()