import argparse
import time
import subprocess
import threading
import statistics
from datetime import datetime
from cassandra.cluster import Cluster
from pymongo import MongoClient
import signal
import sys
import os

class UnifiedBenchmark:
    def __init__(self):
        self.running_processes = []
    
    def cleanup_processes(self):
        """Clean up any running processes"""
        for proc in self.running_processes:
            try:
                proc.terminate()
                proc.wait(timeout=5)
            except:
                proc.kill()
    
    def clear_databases(self):
        """Clear databases before testing"""
        # Clear Cassandra
        cluster = Cluster(['127.0.0.1'])
        session = cluster.connect('taxi')
        tables = [
            'trips_by_borough_hour',
            'trips_revenue_by_borough_hour', 
            'trips_passenger_distribution',
            'abnormal_trips',
            'trips_top_zones_global'
        ]
        for table in tables:
            session.execute(f"TRUNCATE TABLE {table}")
        cluster.shutdown()
        
        # Clear MongoDB
        client = MongoClient('mongodb://localhost:27017')
        client.taxi_db.taxi_events.delete_many({})
        client.close()
    
    # ==================== INGESTION BENCHMARK ====================
    
    def benchmark_batch_ingestion(self, batch_sizes=[25, 50, 100, 200, 500]):
        """Test batch ingestion performance using your existing scripts"""
        print("=== BATCH INGESTION BENCHMARK ===")
        
        results = {}
        
        for batch_size in batch_sizes:
            print(f"\nTesting batch size: {batch_size}")
            
            # Clear databases
            self.clear_databases()
            
            # Test Cassandra ingestion
            print(f"  Testing Cassandra (batch_size={batch_size})...")
            start_time = time.time()
            
            # Run your existing cassandra pipeline
            cass_process = subprocess.Popen([
                'python', 'pipeline/pipeline_cassandra.py',
                '--max_messages', '2000',
                '--batch_size', str(batch_size)
            ])
            
            self.running_processes.append(cass_process)
            cass_process.wait()
            
            cass_time = time.time() - start_time
            cass_throughput = 2000 / cass_time
            
            # Clear databases again for MongoDB test
            self.clear_databases()
            
            # Test MongoDB ingestion
            print(f"  Testing MongoDB (batch_size={batch_size})...")
            start_time = time.time()
            
            # Run your existing mongo pipeline
            mongo_process = subprocess.Popen([
                'python', 'pipeline/pipeline_mongo.py',
                '--max_messages', '2000',
                '--batch_size', str(batch_size)
            ])
            
            self.running_processes.append(mongo_process)
            mongo_process.wait()
            
            mongo_time = time.time() - start_time
            mongo_throughput = 2000 / mongo_time
            
            results[batch_size] = {
                'cassandra': {
                    'total_time': cass_time,
                    'throughput': cass_throughput
                },
                'mongodb': {
                    'total_time': mongo_time,
                    'throughput': mongo_throughput
                },
                'messages': 2000
            }
            
            print(f"    Cassandra: {cass_throughput:.2f} msg/s")
            print(f"    MongoDB: {mongo_throughput:.2f} msg/s")
        
        return results
    
    def benchmark_streaming_ingestion(self):
        """Test streaming ingestion performance using your existing scripts"""
        print("\n=== STREAMING INGESTION BENCHMARK ===")
        
        # Test Cassandra streaming
        print("  Testing Cassandra streaming...")
        start_time = time.time()
        
        cass_process = subprocess.Popen([
            'python', 'pipeline/pipeline_cassandra.py',
            '--max_messages', '2000',
            '--batch_size', '25'  # Default for Cassandra
        ])
        
        self.running_processes.append(cass_process)
        cass_process.wait()
        
        cass_time = time.time() - start_time
        cass_throughput = 2000 / cass_time
        
        # Clear databases for MongoDB test
        self.clear_databases()
        
        # Test MongoDB streaming
        print("  Testing MongoDB streaming...")
        start_time = time.time()
        
        mongo_process = subprocess.Popen([
            'python', 'pipeline/pipeline_mongo.py',
            '--max_messages', '2000',
            '--batch_size', '1000'  # Default for MongoDB
        ])
        
        self.running_processes.append(mongo_process)
        mongo_process.wait()
        
        mongo_time = time.time() - start_time
        mongo_throughput = 2000 / mongo_time
        
        streaming_results = {
            'cassandra': {
                'total_time': cass_time,
                'throughput': cass_throughput
            },
            'mongodb': {
                'total_time': mongo_time,
                'throughput': mongo_throughput
            }
        }
        
        print(f"  Cassandra: {cass_throughput:.2f} msg/s")
        print(f"  MongoDB: {mongo_throughput:.2f} msg/s")
        return streaming_results
    
    # ==================== QUERY PERFORMANCE BENCHMARK ====================
    
    def __init__(self):
        self.cassandra_cluster = Cluster(['127.0.0.1'])
        self.cassandra_session = self.cassandra_cluster.connect('taxi')
        self.mongodb_client = MongoClient('mongodb://localhost:27017')
        self.mongodb_collection = self.mongodb_client.taxi_db.taxi_events
        self.running_processes = []
    
    def cassandra_top_zones_by_revenue(self):
        """Top zones by revenue - FIXED: Query all and sort in Python"""
        query = """
        SELECT pickup_hour, pickup_borough, total_revenue 
        FROM trips_revenue_by_borough_hour
        """
        start_time = time.time()
        rows = self.cassandra_session.execute(query)
        
        # Sort in Python and take top 20
        sorted_rows = sorted([r for r in rows if r.total_revenue], 
                            key=lambda x: x.total_revenue, reverse=True)[:20]
        
        duration = time.time() - start_time
        return duration

    def cassandra_top_zones_by_volume(self):
        """Top zones by volume - FIXED: Query all and sort in Python"""
        query = """
        SELECT pickup_hour, pickup_borough, trip_count
        FROM trips_top_zones_global
        """
        start_time = time.time()
        rows = self.cassandra_session.execute(query)
        
        # Sort in Python and take top 10
        sorted_rows = sorted([r for r in rows if r.trip_count], 
                            key=lambda x: x.trip_count, reverse=True)[:10]
        
        duration = time.time() - start_time
        return duration

    def cassandra_passenger_distribution(self):
        """Passenger distribution - FIXED: Query all and sort in Python"""
        query = """
        SELECT passenger_count, trip_count 
        FROM trips_passenger_distribution
        """
        start_time = time.time()
        rows = self.cassandra_session.execute(query)
        
        # Sort by passenger_count
        sorted_rows = sorted([r for r in rows if r.passenger_count], 
                            key=lambda x: x.passenger_count)
        
        duration = time.time() - start_time
        return duration

    def cassandra_abnormal_trips(self):
        """Abnormal trips - This works fine with your schema"""
        query = """
        SELECT pickup_borough, pickup_datetime, trip_id, anomaly_type, speed_kmh, trip_distance
        FROM abnormal_trips 
        LIMIT 50
        """
        start_time = time.time()
        rows = self.cassandra_session.execute(query)
        duration = time.time() - start_time
        return duration

    def mongodb_top_zones_by_revenue(self):
        """Top zones by revenue - MongoDB equivalent"""
        pipeline = [
            {
                "$project": {
                    "borough": "$metadata.pickup_borough",
                    "hour": {"$hour": "$pickup_datetime"},
                    "fare": "$metrics.fare_amount"
                }
            },
            {
                "$group": {
                    "_id": { 
                        "borough": "$borough", 
                        "hour": "$hour" 
                    },
                    "total_revenue": {"$sum": "$fare"},
                    "trip_count": {"$sum": 1},
                    "avg_fare": {"$avg": "$fare"}
                }
            },
            {"$sort": {"total_revenue": -1}},
            {"$limit": 20}
        ]
        start_time = time.time()
        list(self.mongodb_collection.aggregate(pipeline))
        duration = time.time() - start_time
        return duration

    def mongodb_top_zones_by_volume(self):
        """Top zones by volume - MongoDB equivalent"""
        pipeline = [
            {
                "$group": {
                    "_id": {
                        "borough": "$metadata.pickup_borough",
                        "hour": {"$hour": "$pickup_datetime"}
                    },
                    "trip_count": {"$sum": 1},
                    "total_revenue": {"$sum": "$metrics.fare_amount"},
                    "avg_distance": {"$avg": "$metrics.trip_distance"}
                }
            },
            {
                "$sort": {"trip_count": -1}
            },
            {
                "$limit": 10
            }
        ]
        start_time = time.time()
        list(self.mongodb_collection.aggregate(pipeline))
        duration = time.time() - start_time
        return duration

    def mongodb_passenger_distribution(self):
        """Passenger distribution - MongoDB equivalent"""
        pipeline = [
            {
                "$group": {
                    "_id": "$metadata.passenger_count",
                    "count": {"$sum": 1},
                    "avg_fare": {"$avg": "$metrics.fare_amount"},
                    "avg_distance": {"$avg": "$metrics.trip_distance"}
                }
            },
            {"$sort": {"_id": 1}},
            {
                "$project": {
                    "passenger_count": "$_id",
                    "trip_count": "$count",
                    "avg_fare": {"$round": ["$avg_fare", 2]},
                    "avg_distance": {"$round": ["$avg_distance", 2]},
                    "_id": 0
                }
            }
        ]
        start_time = time.time()
        list(self.mongodb_collection.aggregate(pipeline))
        duration = time.time() - start_time
        return duration

    def mongodb_abnormal_trips(self):
        """Abnormal trips - MongoDB equivalent"""
        pipeline = [
            {
                "$match": {
                    "$or": [
                        {"metrics.trip_distance": {"$lte": 0}},
                        {"metrics.speed_kmh": {"$gt": 120}},
                        {"metrics.fare_amount": {"$lte": 0}},
                        {"metrics.fare_amount": {"$gt": 500}}
                    ]
                }
            },
            {
                "$project": {
                    "trip_id": 1,
                    "pickup_datetime": 1,
                    "borough": "$metadata.pickup_borough",
                    "distance": "$metrics.trip_distance",
                    "speed": "$metrics.speed_kmh",
                    "fare": "$metrics.fare_amount",
                    "fare_per_km": "$metrics.fare_per_km",
                    "anomaly_type": {
                        "$switch": {
                            "branches": [
                                {
                                    "case": {"$lte": ["$metrics.trip_distance", 0]},
                                    "then": "Distance nulle/négative"
                                },
                                {
                                    "case": {"$gt": ["$metrics.speed_kmh", 120]},
                                    "then": "Vitesse excessive"
                                },
                                {
                                    "case": {"$lte": ["$metrics.fare_amount", 0]},
                                    "then": "Fare négative"
                                },
                                {
                                    "case": {"$gt": ["$metrics.fare_amount", 500]},
                                    "then": "Fare excessive"
                                }
                            ],
                            "default": "Autre anomalie"
                        }
                    }
                }
            },
            {"$sort": {"pickup_datetime": -1}},
            {"$limit": 50}
        ]
        start_time = time.time()
        list(self.mongodb_collection.aggregate(pipeline))
        duration = time.time() - start_time
        return duration

    def run_concurrent_queries(self, query_func, num_concurrent=5):
        """Run concurrent queries to simulate load"""
        results = []
        
        def run_query():
            try:
                duration = query_func()
                results.append(duration)
            except Exception as e:
                print(f"Query error: {e}")
                results.append(float('inf'))  # Error case
        
        threads = []
        for _ in range(num_concurrent):
            t = threading.Thread(target=run_query)
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        return [r for r in results if r != float('inf')]
    
    def benchmark_query_performance(self, load_levels=[1, 3, 5, 10]):
        """Benchmark query performance under different load levels"""
        print("=== QUERY PERFORMANCE UNDER LOAD BENCHMARK ===")
        
        queries = [
            ("Top Zones by Revenue", self.cassandra_top_zones_by_revenue, self.mongodb_top_zones_by_revenue),
            ("Top Zones by Volume", self.cassandra_top_zones_by_volume, self.mongodb_top_zones_by_volume),
            ("Passenger Distribution", self.cassandra_passenger_distribution, self.mongodb_passenger_distribution),
            ("Abnormal Trips", self.cassandra_abnormal_trips, self.mongodb_abnormal_trips)
        ]
        
        results = {}
        
        for query_name, cass_func, mongo_func in queries:
            print(f"\nTesting query: {query_name}")
            results[query_name] = {}
            
            for load in load_levels:
                print(f"  Testing with {load} concurrent queries...")
                
                # Cassandra performance
                cass_times = self.run_concurrent_queries(cass_func, load)
                
                # MongoDB performance  
                mongo_times = self.run_concurrent_queries(mongo_func, load)
                
                results[query_name][load] = {
                    'cassandra': {
                        'avg_time': statistics.mean(cass_times) if cass_times else float('inf'),
                        'min_time': min(cass_times) if cass_times else float('inf'),
                        'max_time': max(cass_times) if cass_times else float('inf'),
                        'total_queries': len(cass_times)
                    },
                    'mongodb': {
                        'avg_time': statistics.mean(mongo_times) if mongo_times else float('inf'),
                        'min_time': min(mongo_times) if mongo_times else float('inf'),
                        'max_time': max(mongo_times) if mongo_times else float('inf'),
                        'total_queries': len(mongo_times)
                    }
                }
                
                print(f"    Cassandra: avg {results[query_name][load]['cassandra']['avg_time']:.3f}s")
                print(f"    MongoDB: avg {results[query_name][load]['mongodb']['avg_time']:.3f}s")
        
        return results
    
    # ==================== SCALABILITY BENCHMARK (Manual) ====================
    
    def test_scalability_manual(self):
        """Manual scalability test - measures current cluster performance"""
        print("=== SCALABILITY BENCHMARK (Manual Scaling) ===")
        print("Current cluster performance measurement...")
        print("To test scalability, manually scale your cluster and run this benchmark again.")
        
        # Measure current performance
        print("\nMeasuring current cluster performance...")
        current_performance = self.measure_current_performance()
        
        print(f"\n📊 Current Cluster Performance:")
        print(f"  Read avg: {current_performance['read_avg']:.3f}s")
        print(f"  Write avg: {current_performance['write_avg']:.3f}s")
        print(f"  Concurrent read avg: {current_performance['concurrent_read_avg']:.3f}s")
        
        return current_performance
    
    def measure_current_performance(self):
        """Measure current cluster performance"""
        import threading
        
        # Test concurrent analytical queries
        read_times = []
        write_times = []
        
        def test_read():
            try:
                cluster = Cluster(['127.0.0.1'])
                session = cluster.connect('taxi')
                start_time = time.time()
                session.execute("SELECT pickup_hour, pickup_borough, total_revenue FROM trips_revenue_by_borough_hour LIMIT 10")
                duration = time.time() - start_time
                read_times.append(duration)
                cluster.shutdown()
            except Exception as e:
                print(f"Read error: {e}")
        
        def test_write():
            try:
                cluster = Cluster(['127.0.0.1'])
                session = cluster.connect('taxi')
                insert_stmt = session.prepare("""
                    INSERT INTO trips_by_borough_hour (
                        pickup_borough, pickup_hour, pickup_datetime, trip_id,
                        dropoff_datetime, passenger_count, trip_distance,
                        fare_amount, speed_kmh, fare_per_km,
                        pickup_zone, dropoff_zone
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """)
                start_time = time.time()
                session.execute(insert_stmt, (
                    "Manhattan", "2025-01-01 12", datetime.now(), 123456789,
                    datetime.now(), 2, 5.0, 15.0, 30.0, 3.0, "Zone_1", "Zone_2"
                ))
                duration = time.time() - start_time
                write_times.append(duration)
                cluster.shutdown()
            except Exception as e:
                print(f"Write error: {e}")
        
        # Run concurrent tests
        threads = []
        for i in range(10):  # 10 concurrent reads
            t = threading.Thread(target=test_read)
            threads.append(t)
            t.start()
        
        for i in range(5):  # 5 concurrent writes
            t = threading.Thread(target=test_write)
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        return {
            'read_avg': statistics.mean(read_times) if read_times else 0,
            'write_avg': statistics.mean(write_times) if write_times else 0,
            'concurrent_read_avg': statistics.mean([r for r in read_times if r]) if read_times else 0,
            'read_count': len(read_times),
            'write_count': len(write_times)
        }
    
    def print_scalability_results(self, results, db_type):
        """Print scalability results"""
        print(f"\n📊 {db_type} PERFORMANCE:")
        print(f"  Read avg: {results['read_avg']:.3f}s")
        print(f"  Write avg: {results['write_avg']:.3f}s")
        print(f"  Concurrent read avg: {results['concurrent_read_avg']:.3f}s")
        print(f"  Read operations: {results['read_count']}")
        print(f"  Write operations: {results['write_count']}")
    
    def run_ingestion_benchmark(self):
        """Run ingestion benchmark only"""
        print("🚀 Running INGESTION benchmark...")
        batch_results = self.benchmark_batch_ingestion()
        streaming_results = self.benchmark_streaming_ingestion()
        
        print("\n📊 INGESTION RESULTS:")
        print("  Batch Ingestion:")
        for batch_size, metrics in batch_results.items():
            cass_tput = metrics['cassandra']['throughput']
            mongo_tput = metrics['mongodb']['throughput']
            print(f"    Batch {batch_size}: Cassandra {cass_tput:.2f} msg/s, MongoDB {mongo_tput:.2f} msg/s")
        print(f"  Streaming Ingestion:")
        cass_stream = streaming_results['cassandra']['throughput']
        mongo_stream = streaming_results['mongodb']['throughput']
        print(f"    Cassandra: {cass_stream:.2f} msg/s, MongoDB: {mongo_stream:.2f} msg/s")
    
    def run_query_benchmark(self):
        """Run query performance benchmark only"""
        print("🚀 Running QUERY PERFORMANCE benchmark...")
        query_results = self.benchmark_query_performance()
        
        print(f"\n🔍 QUERY PERFORMANCE RESULTS:")
        for query_name, load_results in query_results.items():
            print(f"  {query_name}:")
            for load, db_results in load_results.items():
                cass_time = db_results['cassandra']['avg_time']
                mongo_time = db_results['mongodb']['avg_time']
                print(f"    {load} concurrent: Cassandra {cass_time:.3f}s, MongoDB {mongo_time:.3f}s")
    
    def run_scalability_benchmark(self):
        """Run scalability benchmark only"""
        print("🚀 Running SCALABILITY benchmark...")
        print("Note: Manual scaling - please scale your cluster manually and run this benchmark again.")
        current_results = self.test_scalability_manual()
        
        print(f"\n📈 CURRENT CLUSTER PERFORMANCE:")
        self.print_scalability_results(current_results, 'Current Setup')
    
    def run_all_benchmarks(self):
        """Run all benchmarks"""
        print("🚀 Running ALL benchmarks...")
        
        # 1. Ingestion Benchmark
        print("\n" + "="*60)
        print("PART 1: TEMPS D'INGESTION EN BATCH ET STREAMING")
        print("="*60)
        batch_results = self.benchmark_batch_ingestion()
        streaming_results = self.benchmark_streaming_ingestion()
        
        # 2. Query Performance Benchmark
        print("\n" + "="*60)
        print("PART 2: PERFORMANCES DES REQUÊTES TYPiques SOUS CHARGE")
        print("="*60)
        query_results = self.benchmark_query_performance()
        
        # 3. Scalability Benchmark (Manual)
        print("\n" + "="*60)
        print("PART 3: SCALABILITÉ VIA AJOUT/DÉPLOIEMENT DE NŒUDS")
        print("="*60)
        current_results = self.test_scalability_manual()
        
        # Final comprehensive report
        print("\n" + "="*70)
        print("           COMPREHENSIVE BENCHMARK REPORT")
        print("="*70)
        
        print("\n📋 PARTIE 1 - INGESTION TIMES:")
        print("  Batch Ingestion:")
        for batch_size, metrics in batch_results.items():
            cass_tput = metrics['cassandra']['throughput']
            mongo_tput = metrics['mongodb']['throughput']
            print(f"    Batch {batch_size}: Cassandra {cass_tput:.2f} msg/s, MongoDB {mongo_tput:.2f} msg/s")
        print(f"  Streaming Ingestion:")
        cass_stream = streaming_results['cassandra']['throughput']
        mongo_stream = streaming_results['mongodb']['throughput']
        print(f"    Cassandra: {cass_stream:.2f} msg/s, MongoDB: {mongo_stream:.2f} msg/s")
        
        print(f"\n🔍 PARTIE 2 - QUERY PERFORMANCE UNDER LOAD:")
        for query_name, load_results in query_results.items():
            print(f"  {query_name}:")
            for load, db_results in load_results.items():
                cass_time = db_results['cassandra']['avg_time']
                mongo_time = db_results['mongodb']['avg_time']
                print(f"    {load} concurrent: Cassandra {cass_time:.3f}s, MongoDB {mongo_time:.3f}s")
        
        print(f"\n📈 PARTIE 3 - CURRENT CLUSTER PERFORMANCE:")
        print("  Current Setup:")
        print(f"    Read avg: {current_results['read_avg']:.3f}s")
        print(f"    Write avg: {current_results['write_avg']:.3f}s")
        print(f"    Concurrent read avg: {current_results['concurrent_read_avg']:.3f}s")

def main():
    parser = argparse.ArgumentParser(description='Unified Benchmark Suite for NYC Taxi Data Pipeline')
    parser.add_argument(
        'benchmark_type',
        choices=['ingestion', 'query', 'scalability', 'all'],
        help='Type of benchmark to run: ingestion, query, scalability, or all'
    )
    
    args = parser.parse_args()
    
    benchmark = UnifiedBenchmark()
    
    try:
        if args.benchmark_type == 'ingestion':
            benchmark.run_ingestion_benchmark()
        elif args.benchmark_type == 'query':
            benchmark.run_query_benchmark()
        elif args.benchmark_type == 'scalability':
            benchmark.run_scalability_benchmark()
        elif args.benchmark_type == 'all':
            benchmark.run_all_benchmarks()
    finally:
        benchmark.cleanup_processes()

if __name__ == "__main__":
    main()