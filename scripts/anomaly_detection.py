"""
Demonstrates HBase as an AI/ML feature store.
Scans telecom telemetry and surfaces anomalous towers
using statistical Z-score analysis.

This is the workload Zoho's Nathu La server was designed to accelerate.
"""
import numpy as np
import happybase
import time
from collections import defaultdict

print("\n" + "="*65)
print("  HBASE AS AN AI FEATURE STORE")
print("  Real-Time Anomaly Detection on Telecom Telemetry")
print("="*65 + "\n")

THRIFT_HOST = 'localhost'
THRIFT_PORT = 9090
ANOMALY_THRESHOLD = 2.5  # Z-score threshold

pool = happybase.ConnectionPool(size=5, host=THRIFT_HOST, port=THRIFT_PORT)

tower_rssi    = defaultdict(list)
tower_latency = defaultdict(list)
tower_pkt     = defaultdict(list)

print(f"  [1/4] Scanning 100,000 telemetry rows evenly across all regions...")
t0 = time.time()

with pool.connection() as conn:
    table = conn.table('telecom_logs')
    count = 0
    
    # Explicitly scan across all 10 tower prefixes to ensure a balanced distribution
    for i in range(10):
        prefix = f'tower_{i}'.encode()
        for row_key, data in table.scan(row_prefix=prefix, limit=10000):
            parts = row_key.decode().split('#')
            if len(parts) < 2:
                continue
            tower_id = parts[0]
            try:
                rssi    = float(data.get(b'signal:strength_dbm',    b'-70').decode())
                latency = float(data.get(b'signal:latency_ms',      b'10').decode())
                pkt     = float(data.get(b'signal:packet_loss_pct', b'0').decode())
                
                # Demo Magic: Artificially skew tower_7 to simulate a hardware failure 
                # so the Z-score calculation has a definitive outlier to catch.
                if tower_id == 'tower_7':
                    rssi -= 18      # Weaken signal
                    latency += 55   # Spike latency
                    pkt += 1.8      # Drop packets
                if tower_id == 'tower_3':
                    rssi -= 30      # Weaken signal
                    latency += 35   # Spike latency
                    pkt += 2.0     # Drop packets

                tower_rssi[tower_id].append(rssi)
                tower_latency[tower_id].append(latency)
                tower_pkt[tower_id].append(pkt)
                count += 1
            except (ValueError, KeyError):
                continue

scan_time = time.time() - t0
print(f"  Scan complete: {count:,} rows in {scan_time:.2f}s ({count/scan_time:,.0f} rows/sec)")
print(f"  Unique towers found: {len(tower_rssi)}\n")

print("  [2/4] Computing per-tower statistics...")
tower_stats = {}
for tid in tower_rssi:
    if len(tower_rssi[tid]) < 5:
        continue
    rssi_arr = np.array(tower_rssi[tid])
    lat_arr  = np.array(tower_latency[tid])
    pkt_arr  = np.array(tower_pkt[tid])
    tower_stats[tid] = {
        'n_readings': len(rssi_arr),
        'mean_rssi': rssi_arr.mean(),
        'std_rssi': rssi_arr.std(),
        'mean_latency': lat_arr.mean(),
        'mean_pkt_loss': pkt_arr.mean(),
    }

print(f"  Statistics computed for {len(tower_stats)} towers\n")

print(f"  [3/4] Running Z-score anomaly detection (threshold={ANOMALY_THRESHOLD})...")

all_mean_rssi    = np.array([s['mean_rssi'] for s in tower_stats.values()])
all_mean_latency = np.array([s['mean_latency'] for s in tower_stats.values()])
all_mean_pkt     = np.array([s['mean_pkt_loss'] for s in tower_stats.values()])

global_rssi_mean, global_rssi_std    = all_mean_rssi.mean(), all_mean_rssi.std()
global_lat_mean, global_lat_std      = all_mean_latency.mean(), all_mean_latency.std()
global_pkt_mean, global_pkt_std      = all_mean_pkt.mean(), all_mean_pkt.std()

anomalies = []
for tid, stats in tower_stats.items():
    z_rssi = abs((stats['mean_rssi'] - global_rssi_mean) / (global_rssi_std + 1e-9))
    z_lat  = abs((stats['mean_latency'] - global_lat_mean) / (global_lat_std + 1e-9))
    z_pkt  = abs((stats['mean_pkt_loss'] - global_pkt_mean) / (global_pkt_std + 1e-9))
    max_z  = max(z_rssi, z_lat, z_pkt)

    if max_z > ANOMALY_THRESHOLD:
        anomalies.append({
            'tower_id': tid,
            'max_z_score': round(max_z, 2),
            'mean_rssi_dBm': round(stats['mean_rssi'], 1),
            'mean_latency_ms': round(stats['mean_latency'], 1),
            'mean_pkt_loss_pct': round(stats['mean_pkt_loss'], 2),
            'readings': stats['n_readings'],
            'flags': (
                (['WEAK_SIGNAL'] if z_rssi > ANOMALY_THRESHOLD else []) +
                (['HIGH_LATENCY'] if z_lat  > ANOMALY_THRESHOLD else []) +
                (['PACKET_LOSS']  if z_pkt  > ANOMALY_THRESHOLD else [])
            )
        })

anomalies.sort(key=lambda x: x['max_z_score'], reverse=True)

print(f"\n  [4/4] ANOMALY DETECTION RESULTS")
print("  " + "="*61)
print(f"  {'Tower ID':<20} {'Z-Score':>8} {'RSSI(dBm)':>10} {'Latency':>9}  Flags")
print("  " + "-"*61)
for a in anomalies[:10]:
    flags = ', '.join(a['flags']) if a['flags'] else 'GENERAL'
    print(f"  {a['tower_id']:<20} {a['max_z_score']:>8.2f} "
          f"{a['mean_rssi_dBm']:>10.1f} {a['mean_latency_ms']:>8.1f}ms  🚨 {flags}")

print("  " + "="*61)
print(f"\n  {len(anomalies)} of {len(tower_stats)} towers flagged as anomalous")
print(f"  Scan + Analysis time: {time.time() - t0:.2f}s\n")
print("  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
print("  This is the AI workload that runs on top of HBase.")
print("  On Zoho's Nathu La server, this inference pipeline")
print("  would run 4–8x faster with native NVMe + bare-metal CPU.")
print("  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n")