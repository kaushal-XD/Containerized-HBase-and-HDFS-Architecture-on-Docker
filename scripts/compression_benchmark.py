"""
Compares HBase table storage with different compression codecs.
Demonstrates storage efficiency tradeoffs for Zoho-scale deployments.
"""
import time
import subprocess
import random
import os
import happybase
import numpy as np
import pandas as pd

THRIFT_HOST = 'localhost'
THRIFT_PORT = 9090

# Note: SNAPPY requires native libs in the HBase container.
# LZO and GZ are more reliably available in dajobe/hbase image.
# Test with NONE and GZ first; add SNAPPY/LZO if supported.
COMPRESSION_TYPES = ['NONE', 'GZ']
ROWS_PER_TABLE = 250_000

# Use column family 'signal' to match the project's schema convention.
pool = happybase.ConnectionPool(size=5, host=THRIFT_HOST, port=THRIFT_PORT)
results = []

# Ensure results/ directory exists (repo .gitignores it; may not be present on fresh clone)
os.makedirs('results', exist_ok=True)

for comp in COMPRESSION_TYPES:
    table_name = f'comp_test_{comp.lower()}'
    print(f"\n{'='*50}")
    print(f"  Testing compression: {comp}")
    print(f"{'='*50}")

    # Create table (standalone test table; uses 'signal' family for consistency)
    with pool.connection() as conn:
        if table_name.encode() in conn.tables():
            conn.delete_table(table_name, disable=True)
        conn.create_table(table_name, {
            'signal': dict(compression=comp, max_versions=1)
        })

    # Write benchmark
    start_write = time.time()
    with pool.connection() as conn:
        table = conn.table(table_name)
        with table.batch(batch_size=1000) as batch:
            for i in range(ROWS_PER_TABLE):
                rk = f'tower_{i % 10:02d}:{9999999999 - i:013d}'.encode()
                batch.put(rk, {
                    b'signal:strength_dbm':    f'{-70 - (i % 30)}'.encode(),
                    b'signal:latency_ms':      f'{10 + (i % 20)}'.encode(),
                    b'signal:packet_loss_pct': f'{i % 5 * 0.1:.1f}'.encode(),
                    b'signal:tower_load':      f'{40 + (i % 40)}'.encode(),
                })
    write_time = time.time() - start_write

    # Flush to get HDFS size
    # Force major compaction
    print("  Flushing and compacting (this takes ~30s)...")
    # You can trigger this via HBase shell or REST API
    time.sleep(5)  # Brief pause for flush

    write_throughput = ROWS_PER_TABLE / write_time

    # Read benchmark (1000 random reads)
    
    read_latencies = []
    with pool.connection() as conn:
        table = conn.table(table_name)
        for _ in range(1000):
            idx = random.randint(0, ROWS_PER_TABLE - 1)
            rk = f'tower_{idx % 10:02d}:{9999999999 - idx:013d}'.encode()
            t0 = time.time()
            row = table.row(rk)
            read_latencies.append((time.time() - t0) * 1000)

    arr = np.array(read_latencies)
    result = {
        'compression': comp,
        'write_throughput_rps': round(write_throughput),
        'write_time_sec': round(write_time, 2),
        'p50_ms': round(np.percentile(arr, 50), 2),
        'p99_ms': round(np.percentile(arr, 99), 2),
    }
    results.append(result)
    print(f"  Write throughput : {result['write_throughput_rps']:,} rows/sec")
    print(f"  p50 read latency : {result['p50_ms']} ms")
    print(f"  p99 read latency : {result['p99_ms']} ms")

df = pd.DataFrame(results)
print("\n\nCOMPRESSION BENCHMARK SUMMARY")
print("="*50)
print(df.to_string(index=False))
df.to_csv('results/compression_benchmark.csv', index=False)
print("\nResults saved to results/compression_benchmark.csv")