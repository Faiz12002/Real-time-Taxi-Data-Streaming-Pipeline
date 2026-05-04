sh.addShard('shard1ReplSet/shard1:27018');
sh.addShard('shard2ReplSet/shard2:27019');
sh.addShard('shard3ReplSet/shard3:27020');
sh.enableSharding('taxi_db');
sh.shardCollection('taxi_db.taxi_events', { 'metadata.pickup_borough_id': 'hashed' });