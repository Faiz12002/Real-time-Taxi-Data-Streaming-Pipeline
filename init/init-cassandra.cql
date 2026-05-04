CREATE KEYSPACE IF NOT EXISTS taxi
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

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
