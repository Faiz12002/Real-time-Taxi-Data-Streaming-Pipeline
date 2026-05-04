@echo off
echo ============================================================
echo Starting Kafka Cluster with 3 broker(s)
echo ============================================================
echo.

docker-compose -f docker/docker-compose-kafka.yml up -d

echo.
echo Waiting for Kafka brokers to start (60 seconds)...
timeout /t 60 >nul

echo.
echo Creating topic 'taxi.raw'...
docker exec -it broker1 /opt/kafka/bin/kafka-topics.sh --create --topic taxi.raw --bootstrap-server broker1:19092 --partitions 6 --replication-factor 3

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
echo   broker1: localhost:9092
echo   broker2: localhost:9094
echo   broker3: localhost:9096
echo.
echo To stop: docker-compose -f docker-compose-kafka.yml down
echo ============================================================
pause
