import happybase
import time
import csv

connection = happybase.Connection('localhost', port=9090)
table = connection.table('sensor_data')

RANGES = [100, 1000, 5000]
results = []

print("Starting Range Scan Test...")

for scan_limit in RANGES:
    start_time = time.perf_counter()
    
    # We scan starting at 'sensor_0' and grab the next N consecutive rows.
    # In a real time-series query, row_start and row_stop would be your timestamps.
    scanner = table.scan(row_start=b'sensor_0', limit=scan_limit)
    
    count = 0
    for key, data in scanner:
        count += 1
        
    end_time = time.perf_counter()
    
    total_time = end_time - start_time
    throughput = count / total_time if total_time > 0 else 0
    
    print(f"Range Size: {count} rows | Time: {total_time:.4f}s | Speed: {throughput:.2f} rows/sec")
    
    results.append({
        'range_size': count, 
        'total_time_sec': round(total_time, 4), 
        'throughput_rows_per_sec': round(throughput, 2)
    })

# Save to CSV
with open('results/range_scan.csv', 'w', newline='') as f:
    writer = csv.DictWriter(f, fieldnames=['range_size', 'total_time_sec', 'throughput_rows_per_sec'])
    writer.writeheader()
    writer.writerows(results)

print("\nResults saved to results/range_scan.csv")
connection.close()