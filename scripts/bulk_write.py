import happybase
import time
import csv

# Connect to HBase
connection = happybase.Connection('localhost', port=9090)
table_name = 'sensor_data'

# Recreate table cleanly for the test
if table_name.encode() in connection.tables():
    connection.delete_table(table_name, disable=True)
connection.create_table(table_name, {'readings': dict(), 'meta': dict()})
table = connection.table(table_name)

TOTAL_ROWS = 10000
BATCH_SIZES = [100, 500, 1000]
results = []

print(f"Starting Bulk Write Test: {TOTAL_ROWS} rows...")

for batch_size in BATCH_SIZES:
    print(f"\nTesting Batch Size: {batch_size}")
    
    # We use a context manager for the batch, meaning it auto-sends when it hits the batch_size
    batch = table.batch(batch_size=batch_size)
    
    start_time = time.perf_counter()
    
    for i in range(TOTAL_ROWS):
        # Format: sensor_1#<simulated_reversed_time>
        row_key = f'sensor_{i%10}#{9999999999999 - i}'.encode()
        data = {
            b'readings:temp': f'{20 + (i%15)}'.encode(),
            b'readings:humidity': f'{50 + (i%20)}'.encode(),
            b'meta:location': b'nagpur_facility_1'
        }
        batch.put(row_key, data)
        
    # Send any remaining data in the buffer
    batch.send()
    
    end_time = time.perf_counter()
    
    total_time = end_time - start_time
    throughput = TOTAL_ROWS / total_time
    
    print(f"Time taken: {total_time:.4f} seconds")
    print(f"Throughput: {throughput:.2f} rows/second")
    
    results.append({
        'batch_size': batch_size,
        'total_time_sec': round(total_time, 4),
        'throughput_rows_per_sec': round(throughput, 2)
    })

# Save to CSV
with open('results/bulk_write.csv', 'w', newline='') as f:
    writer = csv.DictWriter(f, fieldnames=['batch_size', 'total_time_sec', 'throughput_rows_per_sec'])
    writer.writeheader()
    writer.writerows(results)

print("\nResults saved to results/bulk_write.csv")
connection.close()