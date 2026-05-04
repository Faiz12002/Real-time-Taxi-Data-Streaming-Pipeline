docker-compose -f docker/docker-compose-cassandra.yml up -d
timeout /t 120 >nul
docker exec -it cassandra1 nodetool status
docker exec -i cassandra1 cqlsh < init/init-cassandra.cql
echo Cassandra tables initialized.
