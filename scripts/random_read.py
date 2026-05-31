import happybase
import time
import random
import csv
import numpy as np

connection = happybase.Connection('localhost', port=9090)
table = connection.table('sensor_data')

READ_COUNT = 1000
latencies = []

print(f"Starting Random Read Test: {READ_COUNT} get() calls...")

# Generate random row keys that we know exist from our write script
# Our keys look like: sensor_X#999999999XXXX
keys_to_fetch = [f'sensor_{random.randint(0,9)}#{9999999999999 - random.randint(0, 9999)}'.encode() for _ in range(READ_COUNT)]

total_start = time.perf_counter()

for key in keys_to_fetch:
    start_time = time.perf_counter()
    
    # Point lookup - grabbing a single row
    row = table.row(key)
    
    end_time = time.perf_counter()
    latencies.append(end_time - start_time)

total_end = time.perf_counter()

# Convert to milliseconds for easier reading
latencies_ms = np.array(latencies) * 1000

p50 = np.percentile(latencies_ms, 50)
p95 = np.percentile(latencies_ms, 95)
p99 = np.percentile(latencies_ms, 99)
avg = np.mean(latencies_ms)

print("\n--- Read Latency Results ---")
print(f"Total Time for {READ_COUNT} reads: {total_end - total_start:.4f} seconds")
print(f"Average Latency: {avg:.2f} ms")
print(f"p50 (Median) Latency: {p50:.2f} ms")
print(f"p95 Latency: {p95:.2f} ms")
print(f"p99 Latency: {p99:.2f} ms")

# Save detailed latencies to CSV for potential graphing later
with open('results/random_read.csv', 'w', newline='') as f:
    writer = csv.writer(f)
    writer.writerow(['read_id', 'latency_ms'])
    for idx, lat in enumerate(latencies_ms):
        writer.writerow([idx, round(lat, 4)])

print("\nDetailed latencies saved to results/random_read.csv")
connection.close()