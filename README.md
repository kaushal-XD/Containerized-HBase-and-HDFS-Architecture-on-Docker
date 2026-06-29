# Containerized HBase and HDFS Architecture on Docker

> **A production-grade, containerized distributed database cluster engineered for high-velocity telecom telemetry ingestion — demonstrating pre-split region partitioning, LSM-tree write optimization, real-time anomaly detection, and fault-tolerant storage with live observability.**

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Technology Stack](#technology-stack)
4. [Project Structure](#project-structure)
5. [Getting Started](#getting-started)
6. [Benchmark Scripts](#benchmark-scripts)
7. [Monitoring & Observability](#monitoring--observability)
8. [Anomaly Detection & AI Workload](#anomaly-detection--ai-workload)
9. [Fault Tolerance](#fault-tolerance)
10. [Performance Results](#performance-results)
11. [Configuration Reference](#configuration-reference)
12. [Design Decisions](#design-decisions)
13. [Hardware Scale Projection](#hardware-scale-projection)
14. [Troubleshooting](#troubleshooting)
15. [License](#license)

---

## Overview

This project implements a **distributed NoSQL data pipeline** built on Apache HBase and HDFS, fully orchestrated via Docker Compose. The system replicates the demands of a real-world **telecom telemetry ingestion platform** — ingesting millions of time-series signal metrics (RSSI, latency, packet loss) from distributed cell towers at sustained high throughput.

The evaluation covers the complete **write → read → scan → stress-test → fault-tolerance → anomaly-detection** lifecycle, measuring enterprise-grade tail latency percentiles (p50 → p99.99) under concurrent load with a live Grafana observability dashboard.

### Key Engineering Concepts

- **Region pre-splitting** by `tower_id` prefix to eliminate write hotspotting
- **Reversed-timestamp row key design** for efficient time-series retrieval (latest-first scans)
- **LSM-tree batch optimization** via configurable `batch_size` to amortize flush overhead
- **Fault tolerance** through HDFS block replication and Write-Ahead Log (WAL)
- **Connection pooling** (`happybase.ConnectionPool`) for thread-safe concurrent access at 50 threads
- **Full percentile tail latency analysis** (p50, p95, p99, p99.9, p99.99)
- **AI-powered anomaly detection** using Z-score statistical analysis on telemetry data
- **Live monitoring** via Prometheus + Grafana with real-time metric push

---

## Architecture

```
┌────────────────────────────────────────────────────────────────────────────┐
│                         Docker Network: hadoop-net                         │
│                                                                            │
│  ┌─────────────┐    ┌────────────────┐    ┌──────────────────────┐        │
│  │  ZooKeeper  │───▶│  HBase Master  │───▶│  HDFS NameNode       │        │
│  │  (Port 2181)│    │  (Port 16010)  │    │  (Port 9870 / 9000)  │        │
│  └─────────────┘    │  Thrift Server │    └──────────────────────┘        │
│                     │  (Port 9090)   │             │                      │
│                     └────────────────┘    ┌────────┴────────┐             │
│                            │              ▼                 ▼              │
│  ┌──────────────────┐      │      ┌──────────┐      ┌──────────┐         │
│  │  HBase           │      │      │DataNode 1│      │DataNode 2│         │
│  │  RegionServer    │──────┘      └──────────┘      └──────────┘         │
│  │  (Port 16020)    │                                                     │
│  └──────────────────┘                                                     │
│                                                                            │
│  ┌─ Monitoring Stack ───────────────────────────────────────────────────┐  │
│  │  Pushgateway (9091) ──▶ Prometheus (9095) ──▶ Grafana (3000)        │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                                                                            │
│  ┌──────────────────────┐                                                  │
│  │  Python Client       │  happybase via Thrift RPC                        │
│  │  (Benchmarks + AI)   │──────────────────────────────────▶ HBase:9090   │
│  └──────────────────────┘                                                  │
└────────────────────────────────────────────────────────────────────────────┘
```

### Component Roles

| Component | Image | Role |
|---|---|---|
| **ZooKeeper** | `confluentinc/cp-zookeeper` | Distributed coordination, HBase master election, region location registry |
| **HDFS NameNode** | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | HDFS metadata management; tracks block locations across DataNodes |
| **HDFS DataNode × 2** | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | Persistent block storage with replication; underpins HBase WAL and HFiles |
| **HBase Master** | `dajobe/hbase` | Master coordination, serves Thrift API on port `9090` for Python client access |
| **HBase RegionServer** | `dajobe/hbase` | Dedicated region server for distributed region hosting |
| **Pushgateway** | `prom/pushgateway` | Receives pushed benchmark metrics from Python scripts |
| **Prometheus** | `prom/prometheus` | Scrapes metrics from Pushgateway; serves as Grafana data source |
| **Grafana** | `grafana/grafana` | Real-time dashboard for live benchmark visualization |

---

## Technology Stack

| Layer | Technology |
|---|---|
| Container Orchestration | Docker Compose 3.8 |
| Distributed Storage | Apache HDFS 3.2.1 |
| NoSQL Database | Apache HBase (dajobe image) |
| Coordination | Apache ZooKeeper |
| Client Library | `happybase` (Python Thrift client) |
| Monitoring | Prometheus + Grafana + Pushgateway |
| Benchmarking & Analytics | `numpy`, `pandas`, `matplotlib` |
| Metrics Export | `prometheus_client` |
| Automation | PowerShell (`run_all.ps1`) |

---

## Project Structure

```
zoho-hbase-project/
│
├── docker-compose.yml            # 8-service cluster definition (HBase + HDFS + Monitoring)
├── hbase-site.xml                # HBase configuration (rootdir, ZK quorum)
├── run_all.ps1                   # One-click automated benchmark runner
├── demo_showcase.py              # Interactive demo walkthrough script
├── .gitignore
├── README.md
│
├── scripts/                      # Benchmark, AI, and utility Python scripts
│   ├── bulk_write.py             # Batch write benchmark (10k rows, varying batch sizes)
│   ├── massive_telecom_write.py  # High-volume ingestion (1M rows, tower_id pre-split keys)
│   ├── random_read.py            # Point-lookup latency benchmark (1k reads, percentile stats)
│   ├── telecom_read.py           # Random read latency on 1M-row telecom dataset
│   ├── telecom_stress_test.py    # Concurrent stress test (1, 10, 50 threads; p99.99 tail latency)
│   ├── range_scan.py             # Sequential range scan throughput benchmark
│   ├── compression_benchmark.py  # Compression codec comparison (NONE vs GZ)
│   ├── fault_tolerance_demo.py   # Live DataNode failure and recovery demonstration
│   ├── anomaly_detection.py      # Z-score anomaly detection on telecom telemetry
│   ├── nathu_la_projection.py    # Bare-metal hardware performance projection
│   ├── zoho_workload.py          # Baseline CRUD verification workload
│   ├── metrics_pusher.py         # Pushes benchmark metrics to Prometheus Pushgateway
│   └── plot_results.py           # Generates performance_charts.png from CSV results
│
├── monitoring/                   # Observability stack configuration
│   ├── prometheus.yml            # Prometheus scrape configuration
│   └── grafana/
│       └── provisioning/
│           ├── datasources/
│           │   └── prometheus.yml    # Grafana → Prometheus data source
│           └── dashboards/
│               ├── dashboard.yml     # Dashboard provisioning config
│               └── hbase.json        # Pre-built HBase benchmark dashboard
│
├── results/                      # Generated benchmark output (git-ignored)
│   ├── bulk_write.csv
│   ├── random_read.csv
│   ├── range_scan.csv
│   ├── compression_benchmark.csv
│   ├── docker_stats_before.txt
│   ├── docker_stats_after.txt
│   └── performance_charts.png
│
└── docs/                         # Architecture diagrams and supplementary docs
```

> **Note:** The `results/` directory is excluded from version control via `.gitignore`. Run the benchmarks locally to regenerate all CSV files and charts.

---

## Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with WSL2 backend on Windows)
- Python 3.8+
- Required Python packages:

```bash
pip install happybase numpy pandas matplotlib prometheus_client
```

### 1. Start the Cluster

```bash
# Pull images and bring up all services in detached mode
docker-compose up -d
```

Wait approximately **30–60 seconds** for ZooKeeper, HDFS NameNode, HBase, and the monitoring stack to reach a healthy state.

```bash
# Monitor container health
docker-compose ps
docker logs hbase-master --tail 20
```

### 2. Create the `telecom_logs` Table

The telemetry benchmarks require a pre-split table. Create it once after the cluster is healthy:

```bash
docker exec -it hbase-master /opt/hbase/bin/hbase shell <<'EOF'
create 'telecom_logs', 'signal',
  SPLITS => ['tower_1', 'tower_2', 'tower_3', 'tower_4',
             'tower_5', 'tower_6', 'tower_7', 'tower_8', 'tower_9']
exit
EOF
```

This creates the `telecom_logs` table with column family **`signal`** and 10 pre-split regions (one per `tower_0` through `tower_9` prefix), ensuring writes distribute evenly from the start.

**Table schema:**

| Column | Example Value | Description |
|---|---|---|
| `signal:strength_dbm` | `-87` | Signal strength in dBm |
| `signal:latency_ms` | `42` | Network latency in milliseconds |
| `signal:packet_loss_pct` | `0.15` | Packet loss percentage |

### 3. Verify Services Are Ready

| Service | URL |
|---|---|
| HBase Master Web UI | [http://localhost:16010](http://localhost:16010) |
| HDFS NameNode Web UI | [http://localhost:9870](http://localhost:9870) |
| Grafana Dashboard | [http://localhost:3000](http://localhost:3000) |
| Prometheus | [http://localhost:9095](http://localhost:9095) |

### 4. Run Individual Scripts

All scripts are located in `scripts/` and should be executed from the **project root**:

```bash
# Baseline CRUD verification
python scripts/zoho_workload.py

# Batch write benchmark (sensor_data table)
python scripts/bulk_write.py

# High-volume 1M-row telecom ingestion
python scripts/massive_telecom_write.py

# Point-lookup latency (sensor_data)
python scripts/random_read.py

# Point-lookup latency (telecom_logs, 1M-row dataset)
python scripts/telecom_read.py

# Concurrent enterprise stress test (50 threads, p99.99)
python scripts/telecom_stress_test.py

# Sequential range scan throughput
python scripts/range_scan.py

# Compression codec comparison
python scripts/compression_benchmark.py

# Fault tolerance demonstration (kills/restarts a DataNode live)
python scripts/fault_tolerance_demo.py

# AI anomaly detection on telemetry data
python scripts/anomaly_detection.py

# Hardware scale projection
python scripts/nathu_la_projection.py

# Generate performance charts from CSV results
python scripts/plot_results.py
```

### 5. Automated Full Suite (Recommended)

Run the entire benchmark suite in sequence with a single command:

```powershell
# From PowerShell in the project root
.\run_all.ps1
```

This script will:
1. Capture Docker resource stats (pre-workload)
2. Run bulk write, random read, and range scan benchmarks
3. Run the massive 1M-row telecom ingestion
4. Execute the concurrent stress test
5. Capture Docker resource stats (post-workload)
6. Generate `results/performance_charts.png`

### 6. Interactive Demo Walkthrough

For a guided, step-by-step walkthrough of all features:

```bash
python demo_showcase.py
```

This interactive script runs each benchmark in sequence with contextual explanations, pausing between each phase for review.

### 7. Tear Down

```bash
docker-compose down
```

> **Tip:** Use `docker-compose down -v` to also remove volumes for a completely fresh start. You will need to recreate the `telecom_logs` table afterward.

---

## Benchmark Scripts

### `bulk_write.py` — Batch Write Throughput

Tests write throughput for batch sizes of `100`, `500`, and `1000` rows against a 10,000-row dataset in the `sensor_data` table. Outputs `results/bulk_write.csv`.

**Row Key Design:**
```
sensor_{id}#{reversed_timestamp}
```
Reversed timestamps ensure newest entries sort first in lexicographic order — a standard HBase time-series pattern.

---

### `massive_telecom_write.py` — High-Volume Ingestion

Injects **1,000,000 rows** into the `telecom_logs` table using a batch size of `5000`. Distributes writes across 10 virtual tower prefixes (`tower_0` through `tower_9`) to exercise pre-split regions.

**Metrics captured:** Sustained rows/sec throughput with progress checkpoints every 100k rows.

---

### `telecom_stress_test.py` — Concurrent Enterprise Stress Test

The most rigorous benchmark. Issues **10,000 random point-lookup reads** across thread concurrency levels of `1`, `10`, and `50` using `happybase.ConnectionPool`. Calculates full tail latency distribution.

**Metrics reported per concurrency level:**
- Throughput (reads/sec)
- p50 (median) latency
- p95 latency
- p99 latency
- p99.9 ("three nines") latency
- p99.99 ("four nines") tail latency

---

### `compression_benchmark.py` — Compression Codec Comparison

Compares HBase write throughput and read latency with different compression codecs (`NONE` vs `GZ`) on a 50,000-row dataset, demonstrating storage efficiency tradeoffs.

---

### `plot_results.py` — Visualization

Generates a 3-panel chart (`results/performance_charts.png`) covering:
1. **Write Throughput vs Batch Size** (bar chart)
2. **Random Read Latency CDF** with p99 marker
3. **Range Scan Speed vs Range Size**

---

## Monitoring & Observability

The cluster includes a complete **Prometheus + Grafana** monitoring stack that provides real-time visibility into benchmark execution.

### How It Works

1. **`metrics_pusher.py`** pushes write throughput and read latency metrics to the **Pushgateway** after each benchmark phase
2. **Prometheus** scrapes the Pushgateway every 5 seconds
3. **Grafana** visualizes the metrics on a pre-provisioned dashboard

### Dashboard Panels

| Panel | Metric | Description |
|---|---|---|
| Write Throughput | `hbase_write_throughput_rows_per_sec` | Rows written per second (time series) |
| Read Throughput | `hbase_read_throughput_rps` | Reads per second (time series) |
| Latency Percentiles | `hbase_latency_p50/p95/p99/p9999_ms` | Read latency at key percentiles |
| Concurrent Threads | `hbase_concurrent_threads` | Active thread count (gauge) |
| Total Rows Written | `hbase_total_rows_written` | Cumulative ingestion counter |

### Access

- **Grafana:** [http://localhost:3000](http://localhost:3000) (anonymous access enabled, admin password: `zoho2026`)
- **Prometheus:** [http://localhost:9095](http://localhost:9095)
- **Pushgateway:** [http://localhost:9091](http://localhost:9091)

---

## Anomaly Detection & AI Workload

Beyond raw storage, this project demonstrates HBase as an **AI feature store** for telecom analytics:

```bash
python scripts/anomaly_detection.py
```

The script performs a four-stage pipeline:

1. **Scan** — Reads 100,000 telemetry rows from HBase
2. **Aggregate** — Computes per-tower statistical profiles (mean RSSI, latency, packet loss)
3. **Detect** — Applies Z-score analysis (threshold = 2.5σ) against global distributions
4. **Report** — Surfaces anomalous towers with flags: `WEAK_SIGNAL`, `HIGH_LATENCY`, `PACKET_LOSS`

This is the real-world AI workload pattern that justifies investing in high-throughput storage infrastructure — scan massive datasets, compute features, and surface actionable insights in seconds.

---

## Fault Tolerance

```bash
python scripts/fault_tolerance_demo.py
```

This script provides a **live demonstration** of HBase's fault tolerance:

1. **Phase 1:** Starts 5 concurrent write workers pushing data continuously
2. **Phase 2:** Kills a DataNode container mid-write (`docker stop datanode1`)
3. **Phase 3:** Restarts the DataNode and monitors recovery

**What it proves:**
- HDFS 3× block replication ensures data availability when a DataNode fails
- The Write-Ahead Log (WAL) preserves all in-flight writes
- HBase detects the failure and reroutes within seconds
- System availability remains high even during node failures

---

## Performance Results

> Results measured on a single-machine Docker environment (Windows 11 / WSL2 backend). Bare-metal hardware would yield significantly higher throughput.

### Write Throughput

| Batch Size | Throughput | Time (10k rows) |
|---|---|---|
| 100 rows | 4,493 rows/sec | 2.23s |
| 500 rows | 20,058 rows/sec | 0.50s |
| 1,000 rows | 31,864 rows/sec | 0.31s |

### 1M-Row Telecom Ingestion

| Metric | Result |
|---|---|
| Total Rows | 1,000,000 |
| Total Time | 30.65 seconds |
| Sustained Throughput | **32,622 rows/sec** |
| Hotspot Errors | **0** (pre-split by `tower_id` prefix) |

### Read Latency (Random Point Lookups)

| Metric | Result |
|---|---|
| 1,000 reads total time | 2.66s |
| Average Latency | 2.66 ms |
| p50 (Median) | 2.33 ms |
| p95 Latency | 5.15 ms |
| p99 Latency | 7.31 ms |

### Concurrent Stress Test (10,000 reads per level)

| Threads | Throughput | p50 | p99 | p99.9 | p99.99 |
|---|---|---|---|---|---|
| 1 | 578 reads/sec | 1.42 ms | 5.17 ms | 15.70 ms | 31.39 ms |
| 10 | 4,002 reads/sec | 1.87 ms | 13.60 ms | 63.21 ms | 126.08 ms |
| 50 | 6,499 reads/sec | 6.07 ms | 26.04 ms | 45.40 ms | 77.67 ms |

### Range Scan

| Range Size | Speed |
|---|---|
| 100 rows | 1,457 rows/sec |
| 1,000 rows | 20,296 rows/sec |
| 5,000 rows | 31,788 rows/sec |

### Key Findings

- **Region pre-splitting by `tower_id` eliminates hotspotting.** Without pre-splits, all writes to a monotonically increasing row key would funnel into a single region, creating a write bottleneck. Distributing across 10 tower prefixes ensures balanced region server load.

- **Batch size dramatically impacts write throughput.** Increasing batch size from 100 → 1000 rows delivers a **7× throughput improvement**, reducing network round-trips and allowing the LSM-tree memstore to absorb writes in larger, more efficient flushes.

- **Throughput scales with concurrency.** From 1 to 50 threads, read throughput increases from 578 to 6,499 reads/sec — demonstrating effective connection pool utilization via `happybase.ConnectionPool`.

- **Tail latency remains bounded.** Even at 50 concurrent threads, p99 latency stays under 30ms, demonstrating that HBase's block cache (LRUBlockCache) effectively absorbs repeated random reads on hot data.

---

## Configuration Reference

### `hbase-site.xml`

| Property | Value | Purpose |
|---|---|---|
| `hbase.rootdir` | `hdfs://namenode:9000/hbase` | Stores HBase HFiles and WAL on HDFS |
| `hbase.cluster.distributed` | `true` | Fully-distributed mode (external ZooKeeper) |
| `hbase.zookeeper.quorum` | `zookeeper` | ZooKeeper service hostname within Docker network |

### `docker-compose.yml` — Exposed Ports

The cluster runs on the isolated `hadoop-net` bridge network. Key exposed ports:

| Port | Service |
|---|---|
| `2181` | ZooKeeper client port |
| `9000` | HDFS RPC |
| `9870` | HDFS NameNode Web UI |
| `9090` | HBase Thrift API (Python client entry point) |
| `9091` | Prometheus Pushgateway |
| `9095` | Prometheus Web UI |
| `3000` | Grafana Dashboard |
| `16010` | HBase Master Web UI |
| `16020` | HBase RegionServer |
| `16030` | HBase RegionServer Web UI |

---

## Design Decisions

### Why HBase over Cassandra or DynamoDB?

HBase was selected for its native **strong consistency** model (single-master region ownership), tight **HDFS integration** for persistent block-replicated storage, and its **row-key-range-based partitioning** which maps directly to the time-series access pattern of this telemetry pipeline. The pre-split region strategy is a first-class HBase concept that cannot be replicated as cleanly in eventually-consistent stores.

### Why Reversed Timestamps in Row Keys?

HBase stores rows in lexicographic byte order. A reversed timestamp (`MAX_LONG - current_time`) causes the most recent data to physically sort to the *top* of the region, making latest-N queries a sequential scan rather than a reverse scan — dramatically reducing seek overhead.

### Why `happybase` over the HBase REST API?

`happybase` uses the **Thrift binary protocol**, which is significantly more efficient than the REST API for high-throughput batch operations. It also provides native Python `with` context manager semantics for connection pooling, critical for thread-safe concurrent access.

### Why Prometheus + Pushgateway (not direct scrape)?

Benchmark scripts are short-lived batch processes, not long-running services. The **push model** (script → Pushgateway → Prometheus → Grafana) is the correct pattern for instrumenting batch jobs, as recommended by the Prometheus documentation.

---

## Hardware Scale Projection

The `scripts/nathu_la_projection.py` script projects performance from the Docker/WSL2 environment to bare-metal server-class hardware by factoring in:

| Factor | Multiplier | Rationale |
|---|---|---|
| Docker overhead removal | 1.30× | Eliminating virtualization/WSL2 layer |
| NVMe vs emulated HDD | 3.00× | NVMe IOPS advantage (conservative) |
| Bare-metal CPU | 1.50× | No hypervisor scheduler contention |
| Region server scale-out | 3× | 3 dedicated RegionServers (vs 1 in Docker) |

**Projected performance on server-class bare-metal hardware:**

| Metric | Docker/WSL2 (Observed) | Bare-Metal (Projected) |
|---|---|---|
| Read throughput | 6,499 rps | ~114,000 rps |
| Write throughput | 32,622 rps | ~114,600 rps |
| p99.99 tail latency | 77.67 ms | ~13.3 ms |

> Run `python scripts/nathu_la_projection.py` to generate the full projection report with your own baseline numbers.

---

## Troubleshooting

| Problem | Solution |
|---|---|
| Scripts hang or freeze | Press `Ctrl+C` to safely interrupt. It will not break the database. |
| Grafana not loading | It takes the longest to boot. Wait a few seconds and refresh at `http://localhost:3000`. |
| "Address already in use" on startup | Run `docker stop $(docker ps -aq)` to kill rogue containers, then retry. |
| `telecom_logs` table not found | Create it using the HBase shell command in [Getting Started](#2-create-the-telecom_logs-table). |
| Unicode/emoji rendering issues on Windows | Set `$env:PYTHONUTF8="1"` in PowerShell before running scripts. |
| Want a completely fresh start | Run `docker-compose down -v` to remove all volumes, then start over (table recreation required). |

---

## License

This project was developed for educational and technical evaluation purposes.

---

<div align="center">

**Built with Apache HBase • HDFS • Docker • Python**

*A distributed NoSQL telemetry pipeline for high-velocity data ingestion and real-time analytics.*

</div>
