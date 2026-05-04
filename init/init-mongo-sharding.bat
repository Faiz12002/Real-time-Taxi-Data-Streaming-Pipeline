@echo off
REM Start the MongoDB sharded cluster
docker compose -f docker/docker-compose-mongo.yml up -d
REM Wait for containers to be ready
timeout /t 5 >nul

REM Initialize config server replica set
docker cp init/init-configsvr.js configsvr:/init-configsvr.js
timeout /t 1 >nul
docker exec -it configsvr mongosh --port 27021 /init-configsvr.js
timeout /t 1 >nul

REM Initialize shard1 replica set
docker cp init/init-shard1.js shard1:/init-shard1.js
timeout /t 1 >nul
docker exec -it shard1 mongosh --port 27018 /init-shard1.js
timeout /t 1 >nul

REM Initialize shard2 replica set
docker cp init/init-shard2.js shard2:/init-shard2.js
timeout /t 1 >nul
docker exec -it shard2 mongosh --port 27019 /init-shard2.js
timeout /t 1 >nul

REM Initialize shard3 replica set
docker cp init/init-shard3.js shard3:/init-shard3.js
timeout /t 1 >nul
docker exec -it shard3 mongosh --port 27020 /init-shard3.js
timeout /t 1 >nul

REM Configure sharding via mongos
docker cp init/init-mongos.js mongos:/init-mongos.js
timeout /t 1 >nul
docker exec -it mongos mongosh --port 27017 /init-mongos.js

echo Sharding setup complete!