import happybase
import time
import random
from metrics_pusher import push_write_metrics  # <-- NEW: Import our bridge

connection = happybase.Connection('localhost', port=9090)
table = connection.table('telecom_logs')

# 1 Million Rows - This will stress the cluster
TOTAL_ROWS = 1000000 
BATCH_SIZE = 5000 # Massive batching to reduce network round-trips

print(f"Starting High-Volume Telemetry Injection: {TOTAL_ROWS:,} rows...")

start_time = time.perf_counter()
batch = table.batch(batch_size=BATCH_SIZE)

for i in range(TOTAL_ROWS):
    # Distributing across 10 virtual towers to utilize our pre-splits
    tower_id = f"tower_{random.randint(0, 9)}"
    
    # Reversed timestamp for time-series optimization
    timestamp = 9999999999999 - i 
    row_key = f"{tower_id}#{timestamp}".encode()
    
    # Simulating telecom metrics
    data = {
        b'signal:strength_dbm': str(random.randint(-110, -50)).encode(),
        b'signal:latency_ms': str(random.randint(15, 120)).encode(),
        b'signal:packet_loss_pct': str(round(random.uniform(0.0, 2.5), 2)).encode()
    }
    
    batch.put(row_key, data)
    
    # Progress indicator & Metrics Push
    if (i + 1) % 100000 == 0:
        elapsed = time.perf_counter() - start_time
        current_throughput = (i + 1) / elapsed
        print(f"Inserted {i + 1:,} rows... ({elapsed:.2f} seconds elapsed)")
        
        # <-- NEW: Push live data to Grafana every 100k rows
        push_write_metrics(
            job_name='hbase_write',
            rows_per_sec=current_throughput,
            batch_size=BATCH_SIZE,
            total_rows=(i + 1)
        )

batch.send() # Flush any remaining in the buffer
end_time = time.perf_counter()

total_time = end_time - start_time
throughput = TOTAL_ROWS / total_time

print("\n--- INJECTION COMPLETE ---")
print(f"Total Time: {total_time:.2f} seconds")
print(f"Sustained Throughput: {throughput:.2f} rows/sec")

# <-- NEW: Push final ending metrics
push_write_metrics(
    job_name='hbase_write', 
    rows_per_sec=throughput, 
    batch_size=BATCH_SIZE, 
    total_rows=TOTAL_ROWS
)

connection.close()