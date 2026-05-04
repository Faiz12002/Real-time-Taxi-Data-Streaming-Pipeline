# data pipeline from the source to mongodb

## run `etl json.ipynb to get data`

## Kafka setup and checking

### 1) Run `init.kafka.bat`

Alternatively you can follow these steps to get the equivalent result:

#### i) Run docker compose file 
`docker-compose -f docker-compose-kafka.yml up -d`

#### ii) Wait for 30s
You can use the command `timeout /t 30` to freeze your cmd for 30s

#### iii) Create topic `taxi.raw`
```
docker exec -it broker1 /opt/kafka/bin/kafka-topics.sh --create --topic taxi.raw --bootstrap-server broker1:19092 --partitions 6 --replication-factor 3
```

#### iv) Test the topic
```
docker exec -it broker1 /opt/kafka/bin/kafka-topics.sh --describe --topic taxi.raw --bootstrap-server broker1:19092
```
You should see something like this:
![test](image.png)

> You can create a topic directly from the producer, and if you already used this method the produer will just skip creating a topic if you already created one.

### 2) Run `mongo_composer.py`

Specify number of shards, it will generate init scripts and a docker compose, along with a batch script that will execute the correct configuration.

### 3) Run`init-mongo-sharding.bat`

Alternatively you can follow these steps to get the equivalent result:

#### i) run `docker compose -f docker-compose-mongo.yml up -d`

#### ii) Wait for 30s
You can use the command `timeout /t 30` to freeze your cmd for 30s

#### iii) Initialize config server replica set
```
docker cp init-configsvr.js configsvr:/init-configsvr.js
docker exec -it configsvr mongosh --port 27019 /init-configsvr.js
```

#### iv) Initialize shards replica sets
#####  Initialize shard1 replica set 
> For other shards and their ports make sure you copy paste them from the `init-mongo-sharding.bat` file, here we demonstrate for one shard only.
```
docker cp init-shard1.js shard1:/init-shard1.js
docker exec -it shard1 mongosh --port 27018 /init-shard1.js
```

#### v) Configure sharding via mongos
```
docker cp init-mongos.js mongos:/init-mongos.js
docker exec -it mongos mongosh --port 27017 /init-mongos.js
```

#### Sharding setup complete!

### 4) Run the pipeline of mongodb
Arguments and their possible values
> --max_messages possible values: <number> or none
> With <number> it will stream continuously <number> of messages for a defined batch size.
> If no number is specified, it will stream continuously in an undefinite number of messages in for a defined batch size.
> --batch_size possible values: <number> or none
> With <number> it will stream continuously in a defined number of messages in a batch size of <number>.
> If no number is specified, it will stream continuously in a number of messages in for a defined batch size of 1000.
> none in our context is not a keyword, it's simply not specifying the argument at all.

```
python pipeline_mango.py --max_messages <number OR none> --batch_size <number OR none>
```

### 5) Access to mongos shell

```
docker exec -it mongos mongosh
```
### 6) Check if data is present and count

```
use taxi_db
db.taxi_events.find()
db.taxi_events.find().count()
```
### 7) test queries of part 4



### 1. TOP ZONES PAR REVENUS ET HORAIRES

#### a) Top borough + heure (revenue)

```javascript
db.taxi_events.aggregate([
  {
    $project: {
      borough: "$metadata.pickup_borough",
      hour: { $hour: "$pickup_datetime" },
      fare: "$metrics.fare_amount"
    }
  },
  {
    $group: {
      _id: { 
        borough: "$borough", 
        hour: "$hour" 
      },
      total_revenue: { $sum: "$fare" },
      trip_count: { $sum: 1 },
      avg_fare: { $avg: "$fare" }
    }
  },
  { $sort: { total_revenue: -1 } },
  { $limit: 20 }
])
```

#### b) Top borough par volume de trajets

```javascript
db.taxi_events.aggregate([
  {
    $group: {
      _id: {
        borough: "$metadata.pickup_borough",
        hour: { $hour: "$pickup_datetime" }
      },
      trip_count: { $sum: 1 },
      total_revenue: { $sum: "$metrics.fare_amount" },
      avg_distance: { $avg: "$metrics.trip_distance" }
    }
  },
  {
    $sort: { trip_count: -1 }
  },
  {
    $limit: 10
  }
])
```

#### c) Top borough global (sans distinction d'heure)

```javascript
db.taxi_events.aggregate([
  {
    $group: {
      _id: "$metadata.pickup_borough",
      trip_count: { $sum: 1 },
      total_revenue: { $sum: "$metrics.fare_amount" },
      avg_fare: { $avg: "$metrics.fare_amount" },
      total_distance: { $sum: "$metrics.trip_distance" }
    }
  },
  {
    $sort: { trip_count: -1 }
  }
])
```

---

### 2. DISTRIBUTION DES PASSAGERS

```javascript
db.taxi_events.aggregate([
  {
    $group: {
      _id: "$metadata.passenger_count",
      count: { $sum: 1 },
      avg_fare: { $avg: "$metrics.fare_amount" },
      avg_distance: { $avg: "$metrics.trip_distance" }
    }
  },
  { 
    $sort: { _id: 1 } 
  },
  {
    $project: {
      passenger_count: "$_id",
      trip_count: "$count",
      avg_fare: { $round: ["$avg_fare", 2] },
      avg_distance: { $round: ["$avg_distance", 2] },
      _id: 0
    }
  }
])
```

---

### 3. DÉTECTION DE TRAJETS ANORMAUX

#### a) Recherche complète avec tous les cas anormaux

```javascript
db.taxi_events.find({
  $or: [
    { "metrics.trip_distance": { $lte: 0 } },
    { "metrics.speed_kmh": { $gt: 120 } },
    { "metrics.fare_amount": { $lte: 0 } },
    { "metrics.fare_amount": { $gt: 500 } },
    { 
      $and: [
        { "metrics.trip_distance": { $gt: 0 } },
        { "metrics.fare_per_km": { $gt: 50 } }
      ]
    }
  ]
}).limit(100)
```

#### b) Analyse agrégée des anomalies

```javascript
db.taxi_events.aggregate([
  {
    $facet: {
      "distance_nulle": [
        { $match: { "metrics.trip_distance": { $lte: 0 } } },
        { $count: "count" }
      ],
      "vitesse_excessive": [
        { $match: { "metrics.speed_kmh": { $gt: 120 } } },
        { $count: "count" }
      ],
      "fare_negative": [
        { $match: { "metrics.fare_amount": { $lte: 0 } } },
        { $count: "count" }
      ],
      "fare_excessive": [
        { $match: { "metrics.fare_amount": { $gt: 500 } } },
        { $count: "count" }
      ],
      "ratio_anormal": [
        { 
          $match: { 
            "metrics.trip_distance": { $gt: 0 },
            "metrics.fare_per_km": { $gt: 50 } 
          } 
        },
        { $count: "count" }
      ]
    }
  }
])
```

#### c) Trajets anormaux détaillés avec catégorisation

```javascript
db.taxi_events.aggregate([
  {
    $match: {
      $or: [
        { "metrics.trip_distance": { $lte: 0 } },
        { "metrics.speed_kmh": { $gt: 120 } },
        { "metrics.fare_amount": { $lte: 0 } },
        { "metrics.fare_amount": { $gt: 500 } }
      ]
    }
  },
  {
    $project: {
      trip_id: 1,
      pickup_datetime: 1,
      borough: "$metadata.pickup_borough",
      distance: "$metrics.trip_distance",
      speed: "$metrics.speed_kmh",
      fare: "$metrics.fare_amount",
      fare_per_km: "$metrics.fare_per_km",
      anomaly_type: {
        $switch: {
          branches: [
            { 
              case: { $lte: ["$metrics.trip_distance", 0] }, 
              then: "Distance nulle/négative" 
            },
            { 
              case: { $gt: ["$metrics.speed_kmh", 120] }, 
              then: "Vitesse excessive" 
            },
            { 
              case: { $lte: ["$metrics.fare_amount", 0] }, 
              then: "Fare négative" 
            },
            { 
              case: { $gt: ["$metrics.fare_amount", 500] }, 
              then: "Fare excessive" 
            }
          ],
          default: "Autre anomalie"
        }
      }
    }
  },
  {
    $sort: { pickup_datetime: -1 }
  },
  {
    $limit: 50
  }
])
```

---

### 4. REQUÊTES BONUS (ANALYSES SUPPLÉMENTAIRES)

#### Analyse temporelle - Trajets par jour de la semaine

```javascript
db.taxi_events.aggregate([
  {
    $project: {
      day_of_week: { $dayOfWeek: "$pickup_datetime" },
      hour: { $hour: "$pickup_datetime" },
      fare: "$metrics.fare_amount"
    }
  },
  {
    $group: {
      _id: { day: "$day_of_week", hour: "$hour" },
      trip_count: { $sum: 1 },
      avg_fare: { $avg: "$fare" }
    }
  },
  {
    $sort: { "_id.day": 1, "_id.hour": 1 }
  }
])
```

#### Performance par borough - Statistiques complètes

```javascript
db.taxi_events.aggregate([
  {
    $group: {
      _id: "$metadata.pickup_borough",
      total_trips: { $sum: 1 },
      total_revenue: { $sum: "$metrics.fare_amount" },
      avg_fare: { $avg: "$metrics.fare_amount" },
      avg_distance: { $avg: "$metrics.trip_distance" },
      avg_speed: { $avg: "$metrics.speed_kmh" },
      max_fare: { $max: "$metrics.fare_amount" },
      min_fare: { $min: "$metrics.fare_amount" }
    }
  },
  {
    $project: {
      borough: "$_id",
      total_trips: 1,
      total_revenue: { $round: ["$total_revenue", 2] },
      avg_fare: { $round: ["$avg_fare", 2] },
      avg_distance: { $round: ["$avg_distance", 2] },
      avg_speed: { $round: ["$avg_speed", 2] },
      max_fare: 1,
      min_fare: 1,
      _id: 0
    }
  },
  {
    $sort: { total_revenue: -1 }
  }
])
```


### 8) Get shard distribution

```
db.taxi_events.getShardDistribution()
```

### 9) Optional: Remove data

```
db.taxi_events.deleteMany({})
```


# data pipeline from the source to cassandra

## steps

### 1 - run `cassandra_compose.py`
With `cassandra_compose.py` you will be able to create a `docker-compose-cassandra.yml` with a specified user defined number of nodes, you can specify any number of nodes and a docker compose file will be created, along with an executable script called `init-cassandra.bat` that will run the cql commands written in the generated cql file `init-cassandra.cql` to create the tables.

### 2 - execute both of the docker compose files
run `init-kafka.bat`

else do 
`docker-compose -f docker-compose-cassandra.yml up -d` # (this one might take a while to run)

or just run all services if you have vscode extension

then do `docker exec -i cassandra1 cqlsh < init-cassandra.cql`

run `docker exec -it cassandra1 nodetool status`

### 3- run `pipeline.py`
just stream 3 messages
in cmd: `python pipeline_cassandra.py --max_messages 3`

you have to set a low batch size (3 to 10) if you dont want you're pc to explode, u can do that with `--batch_size` argument at the end

### 4 - check data in cassandra

`docker exec -it cassandra1 cqlsh`

```cql
USE taxi;

SELECT * FROM trips_by_borough_hour;
```

### 5 - check the queries

```cql

SELECT * FROM trips_revenue_by_borough_hour;
SELECT * FROM trips_top_zones_global;
SELECT * FROM trips_passenger_distribution;
SELECT * FROM abnormal_trips;

```