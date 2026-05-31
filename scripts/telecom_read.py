import happybase
import time
import random
import numpy as np

connection = happybase.Connection('localhost', port=9090)
table = connection.table('telecom_logs')

READ_COUNT = 1000
latencies = []

print(f"Starting Random Read Test on 1-Million Row Dataset...")

# Generate 1000 random row keys that we know exist in our massive dataset
keys_to_fetch = [f'tower_{random.randint(0,9)}#{9999999999999 - random.randint(0, 999999)}'.encode() for _ in range(READ_COUNT)]

total_start = time.perf_counter()

for key in keys_to_fetch:
    start_time = time.perf_counter()
    row = table.row(key)  # Fetch the row
    end_time = time.perf_counter()
    latencies.append(end_time - start_time)

total_end = time.perf_counter()

latencies_ms = np.array(latencies) * 1000
p50 = np.percentile(latencies_ms, 50)
p95 = np.percentile(latencies_ms, 95)
p99 = np.percentile(latencies_ms, 99)

print("\n--- Read Latency Results ---")
print(f"Total Time for {READ_COUNT} reads: {total_end - total_start:.4f} seconds")
print(f"p50 (Median) Latency: {p50:.2f} ms")
print(f"p95 Latency: {p95:.2f} ms")
print(f"p99 Latency: {p99:.2f} ms")

connection.close()
