def generate_docker_compose_and_init_js(n_shards, db_name='taxi_db', collection='taxi_events'):
    base_port = 27018
    configsvr_port = base_port + n_shards
    mongos_port = 27017

    # Compose YAML
    compose = [
        "version: '3.8'",
        "services:",
        f"  configsvr:",
        "    image: mongo:6.0",
        "    container_name: configsvr",
        f"    command: mongod --configsvr --replSet configReplSet --port {configsvr_port} --bind_ip_all",
        "    ports:",
        f"      - {configsvr_port}:{configsvr_port}",
    ]
    for i in range(1, n_shards + 1):
        port = base_port + i - 1
        compose += [
            f"  shard{i}:",
            "    image: mongo:6.0",
            f"    container_name: shard{i}",
            f"    command: mongod --shardsvr --replSet shard{i}ReplSet --port {port} --bind_ip_all",
            "    ports:",
            f"      - {port}:{port}",
        ]
    compose += [
        "  mongos:",
        "    image: mongo:6.0",
        "    container_name: mongos",
        "    depends_on:",
        "      - configsvr",
    ]
    for i in range(1, n_shards + 1):
        compose.append(f"      - shard{i}")
    compose += [
        f"    command: mongos --configdb configReplSet/configsvr:{configsvr_port} --port {mongos_port} --bind_ip_all",
        "    ports:",
        f"      - {mongos_port}:{mongos_port}",
    ]

    with open('docker/docker-compose-mongo.yml', 'w') as f:
        f.write('\n'.join(compose))
    print("Generated docker-compose-mongo.yml")

    # JS scripts
    # 1. Config server init
    with open('init/init-configsvr.js', 'w') as f:
        f.write(f"rs.initiate({{ _id: 'configReplSet', configsvr: true, members: [{{ _id: 0, host: 'configsvr:{configsvr_port}' }}] }});\n")
    print("Generated init-configsvr.js")

    # 2. Shard init scripts
    for i in range(1, n_shards + 1):
        port = base_port + i - 1
        with open(f'init/init-shard{i}.js', 'w') as f:
            f.write(f"rs.initiate({{ _id: 'shard{i}ReplSet', members: [{{ _id: 0, host: 'shard{i}:{port}' }}] }});\n")
        print(f"Generated init-shard{i}.js")

    # 3. Mongos/sharding script
    mongos_lines = []
    for i in range(1, n_shards + 1):
        port = base_port + i - 1
        mongos_lines.append(f"sh.addShard('shard{i}ReplSet/shard{i}:{port}');")
    mongos_lines.append(f"sh.enableSharding('{db_name}');")
    mongos_lines.append(f"sh.shardCollection('{db_name}.{collection}', {{ 'metadata.pickup_borough_id': 'hashed' }});")
    with open('init/init-mongos.js', 'w') as f:
        f.write('\n'.join(mongos_lines))
    print("Generated init-mongos.js")

    # Batch script
    batch_lines = [
        "@echo off",
        "REM Start the MongoDB sharded cluster",
        "docker compose -f docker/docker-compose-mongo.yml up -d",
        "REM Wait for containers to be ready",
        "timeout /t 5 >nul",
        "",
        "REM Initialize config server replica set",
        f"docker cp init/init-configsvr.js configsvr:/init-configsvr.js",
        f"timeout /t 1 >nul",
        f"docker exec -it configsvr mongosh --port {configsvr_port} /init-configsvr.js",
        f"timeout /t 1 >nul",
        "",
    ]
    for i in range(1, n_shards + 1):
        port = base_port + i - 1
        batch_lines += [
            f"REM Initialize shard{i} replica set",
            f"docker cp init/init-shard{i}.js shard{i}:/init-shard{i}.js",
            f"timeout /t 1 >nul",
            f"docker exec -it shard{i} mongosh --port {port} /init-shard{i}.js",
            f"timeout /t 1 >nul",

            "",
        ]
    batch_lines += [
        "REM Configure sharding via mongos",
        f"docker cp init/init-mongos.js mongos:/init-mongos.js",
        f"timeout /t 1 >nul",
        f"docker exec -it mongos mongosh --port {mongos_port} /init-mongos.js",
        "",
        "echo Sharding setup complete!",
    ]
    with open('init/init-mongo-sharding.bat', 'w') as f:
        f.write('\n'.join(batch_lines))
    print("Generated init-mongo-sharding.bat")

if __name__ == "__main__":
    n = int(input("How many shards do you want? "))
    generate_docker_compose_and_init_js(n)
