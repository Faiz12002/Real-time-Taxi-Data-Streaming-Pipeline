# cassandra_compose.py
import yaml

def generate_compose(n):
    services = {}
    volumes = {}
    seeds = "cassandra1"

    for i in range(1, n + 1):
        node_name = f"cassandra{i}"

        # Base config for every node
        service_config = {
            "image": "cassandra:4.1",
            "container_name": node_name,
            "hostname": node_name,
            "restart": "unless-stopped",
            "environment": {
                "CASSANDRA_WRITE_REQUEST_TIMEOUT_IN_MS": "30000",
                "CASSANDRA_CLUSTER_NAME": "TaxiCluster",
                "CASSANDRA_SEEDS": seeds,
                "CASSANDRA_DC": "DC1",
                "CASSANDRA_RACK": "RACK1",
                "CASSANDRA_ENDPOINT_SNITCH": "GossipingPropertyFileSnitch",
                # OPTIMIZATION: Limit heap size to run on laptop (384M)
                "MAX_HEAP_SIZE": "1G",
                "HEAP_NEWSIZE": "256M"
            },
            # OPTIMIZATION: Persist data so it survives restart
            "volumes": [
                f"{node_name}_data:/var/lib/cassandra"
            ],
            "networks": ["cassandra_net"]
        }

        # Node 1 Specifics (The Seed / Leader)
        if i == 1:
            service_config["ports"] = ["9042:9042"] # Only expose the seed node to host
            service_config["healthcheck"] = {
                "test": ["CMD", "cqlsh", "-e", "describe keyspaces"],
                "interval": "30s",
                "timeout": "20s",
                "retries": 10
            }

        # Other Nodes (Workers)
        else:
            # Wait for Node 1 to be healthy before starting
            service_config["depends_on"] = {
                "cassandra1": {
                    "condition": "service_healthy"
                }
            }

        services[node_name] = service_config
        volumes[f"{node_name}_data"] = None

    compose = {
        "services": services,
        "volumes": volumes,
        "networks": {
            "cassandra_net": {"driver": "bridge"}
        }
    }

    with open("docker/docker-compose-cassandra.yml", "w") as f:
        yaml.dump(compose, f, sort_keys=False)

def generate_init_bat(n):
    cql_commands = "CREATE KEYSPACE IF NOT EXISTS taxi\nWITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};\n"

    cql_commands += """
USE taxi;

CREATE TABLE IF NOT EXISTS trips_by_borough_hour (
    pickup_borough text,
    pickup_hour text,
    pickup_datetime timestamp,
    trip_id int,
    dropoff_datetime timestamp,
    passenger_count int,
    trip_distance double,
    fare_amount double,
    speed_kmh double,
    fare_per_km double,
    pickup_zone text,
    dropoff_zone text,
    PRIMARY KEY ((pickup_borough, pickup_hour), pickup_datetime, trip_id)
) WITH CLUSTERING ORDER BY (pickup_datetime DESC, trip_id ASC);

CREATE TABLE IF NOT EXISTS trips_revenue_by_borough_hour (
    pickup_hour text,
    pickup_borough text,
    total_revenue counter,
    PRIMARY KEY (pickup_hour, pickup_borough)
);

CREATE TABLE IF NOT EXISTS trips_top_zones_global (
    pickup_hour text,
    pickup_borough text,
    trip_count counter,
    PRIMARY KEY (pickup_hour, pickup_borough)
);

CREATE TABLE IF NOT EXISTS trips_passenger_distribution (
    passenger_count int,
    trip_count counter,
    PRIMARY KEY (passenger_count)
);

CREATE TABLE IF NOT EXISTS abnormal_trips (
    pickup_borough text,
    pickup_datetime timestamp,
    trip_id int,
    anomaly_type text,
    speed_kmh double,
    trip_distance double,
    PRIMARY KEY ((pickup_borough), pickup_datetime, trip_id)
);
"""
    # Write CQL commands to a file
    with open("init/init-cassandra.cql", "w") as f:
        f.write(cql_commands)

    # Create the batch file to run the CQL script inside the cassandra1 container
    bat_content = (
        'docker-compose -f docker/docker-compose-cassandra.yml up -d\n'
        'timeout /t 120 >nul\n'
        'docker exec -it cassandra1 nodetool status\n'
        'docker exec -i cassandra1 cqlsh < init/init-cassandra.cql\n'
        'echo Cassandra tables initialized.\n'
    )
    with open("init/init-cassandra.bat", "w") as f:
        f.write(bat_content)



if __name__ == "__main__":
    n = int(input("Enter number of Cassandra nodes: "))
    generate_compose(n)
    generate_init_bat(n)
    print("Generated docker-compose-cassandra.yml, cassandra-setup-guide.md, init-cassandra.bat, and init-cassandra.cql")
