import happybase
import time
import random
import numpy as np
from concurrent.futures import ThreadPoolExecutor
from metrics_pusher import push_read_metrics  # <-- NEW: Import our bridge

# 1. Create a Thread-Safe Connection Pool to the Thrift Server
POOL_SIZE = 50 
pool = happybase.ConnectionPool(size=POOL_SIZE, host='localhost', port=9090)

TOTAL_READS = 10000  # We need at least 10,000 reads to accurately measure p99.9

def fetch_random_row():
    """Simulates a single dashboard user requesting a random cell tower's telemetry."""
    # Generate a random key that exists in our 1-million row dataset
    key = f'tower_{random.randint(0,9)}#{9999999999999 - random.randint(0, 999999)}'.encode()
    
    start = time.perf_counter()
    
    # Safely borrow a connection from the pool
    with pool.connection() as connection:
        table = connection.table('telecom_logs')
        row = table.row(key)
        
    end = time.perf_counter()
    return (end - start) * 1000  # Return latency in milliseconds

def run_concurrency_test(threads):
    print(f"\n--- Testing with {threads} Concurrent Threads ---")
    start_time = time.perf_counter()

    # 2. Launch the massive concurrent workload
    with ThreadPoolExecutor(max_workers=threads) as executor:
        # executor.map runs the function X times simultaneously
        latencies = list(executor.map(lambda _: fetch_random_row(), range(TOTAL_READS)))

    total_time = time.perf_counter() - start_time
    throughput = TOTAL_READS / total_time

    # 3. Calculate Enterprise Tail Latencies
    p50 = np.percentile(latencies, 50)
    p95 = np.percentile(latencies, 95)       # <-- NEW: Required for Grafana
    p99 = np.percentile(latencies, 99)
    p99_9 = np.percentile(latencies, 99.9)   # The "Three Nines"
    p99_99 = np.percentile(latencies, 99.99) # The "Four Nines"

    print(f"Total Time: {total_time:.2f} seconds")
    print(f"Throughput: {throughput:.2f} reads/sec")
    print(f"p50 (Median): {p50:.2f} ms")
    print(f"p99 Latency : {p99:.2f} ms")
    print(f"p99.9 Latency: {p99_9:.2f} ms")
    print(f"p99.99 Latency: {p99_99:.2f} ms")

    # <-- NEW: Push the latency stats to Grafana
    push_read_metrics(
        job_name='hbase_read',
        reads_per_sec=throughput,
        p50_ms=p50,
        p95_ms=p95,
        p99_ms=p99,
        p9999_ms=p99_99,
        threads=threads
    )

# Run the tests, scaling up the concurrency
thread_levels = [1, 10, 50]

print(f"Starting Enterprise Stress Test: {TOTAL_READS} reads per level.")
for t in thread_levels:
    run_concurrency_test(threads=t)