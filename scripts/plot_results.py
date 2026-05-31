import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
import os

# Ensure the results directory exists
if not os.path.exists('results'):
    print("Error: /results folder not found. Run the workloads first.")
    exit()

# Set up a 1x3 grid for our charts
fig, axes = plt.subplots(1, 3, figsize=(18, 5))
fig.suptitle('HBase Cluster Performance Analysis', fontsize=16, fontweight='bold')

# --- Plot 1: Bulk Write Throughput (Bar Chart) ---
try:
    df_write = pd.read_csv('results/bulk_write.csv')
    axes[0].bar(df_write['batch_size'].astype(str), df_write['throughput_rows_per_sec'], color='skyblue', edgecolor='black')
    axes[0].set_title('Write Throughput vs Batch Size')
    axes[0].set_xlabel('Batch Size (Rows)')
    axes[0].set_ylabel('Throughput (Rows / Second)')
    axes[0].grid(axis='y', linestyle='--', alpha=0.7)
except FileNotFoundError:
    axes[0].set_title('Write Data Missing')

# --- Plot 2: Random Read Latency CDF (Line Chart) ---
try:
    df_read = pd.read_csv('results/random_read.csv')
    # Calculate CDF
    latencies = np.sort(df_read['latency_ms'])
    p = 1. * np.arange(len(latencies)) / (len(latencies) - 1)
    
    axes[1].plot(latencies, p, color='darkorange', linewidth=2)
    axes[1].set_title('Random Read Latency CDF')
    axes[1].set_xlabel('Latency (ms)')
    axes[1].set_ylabel('Cumulative Probability')
    axes[1].grid(True, linestyle='--', alpha=0.7)
    
    # Mark the p99 tail latency
    p99_val = np.percentile(latencies, 99)
    axes[1].axvline(x=p99_val, color='red', linestyle=':', label=f'p99: {p99_val:.2f}ms')
    axes[1].legend()
except FileNotFoundError:
    axes[1].set_title('Read Data Missing')

# --- Plot 3: Range Scan Speed (Line/Bar Chart) ---
try:
    df_scan = pd.read_csv('results/range_scan.csv')
    axes[2].plot(df_scan['range_size'].astype(str), df_scan['throughput_rows_per_sec'], marker='o', color='forestgreen', linewidth=2, markersize=8)
    axes[2].set_title('Scan Speed vs Range Size')
    axes[2].set_xlabel('Range Size (Total Rows Scanned)')
    axes[2].set_ylabel('Scan Speed (Rows / Second)')
    axes[2].grid(True, linestyle='--', alpha=0.7)
except FileNotFoundError:
    axes[2].set_title('Scan Data Missing')

# Final formatting and save
plt.tight_layout()
plt.subplots_adjust(top=0.88)
plt.savefig('results/performance_charts.png', dpi=300)
print("Charts successfully generated and saved to results/performance_charts.png")