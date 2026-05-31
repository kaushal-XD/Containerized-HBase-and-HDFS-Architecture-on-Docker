# Distributed NoSQL Telemetry Pipeline (HBase/HDFS)

> **A containerized, 5-node distributed database cluster engineered for high-velocity telecom telemetry ingestion — demonstrating pre-split region partitioning, LSM-tree write optimization, and zero-copy snapshot fault tolerance.**

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Technology Stack](#technology-stack)
4. [Project Structure](#project-structure)
5. [Getting Started](#getting-started)
6. [Benchmark Scripts](#benchmark-scripts)
7. [Performance Highlights](#performance-highlights)
8. [Configuration](#configuration)
9. [Results & Artifacts](#results--artifacts)
10. [Design Decisions](#design-decisions)
11. [Footer](#footer)

---

## Overview

This project implements a production-grade **distributed NoSQL data pipeline** built on top of Apache HBase and HDFS, fully orchestrated via Docker Compose. The system is designed to replicate the demands of a real-world **telecom telemetry ingestion platform** — ingesting millions of time-series signal metrics (RSSI, latency, packet-loss) from distributed cell towers at sustained high throughput.

The evaluation covers the complete **write → read → scan → stress-test** lifecycle, measuring enterprise-grade tail latency percentiles (p50 → p99.99) under concurrent load.

**Key engineering concepts demonstrated:**
- **Region pre-splitting** by `tower_id` prefix to eliminate write hotspotting from the outset
- **Reversed-timestamp row key design** for efficient time-series retrieval (latest-first scans)
- **LSM-tree (Log-Structured Merge-tree) batch optimization** via configurable `batch_size` to amortize flush overhead
- **Zero-copy snapshot fault tolerance** through HBase's integration with HDFS block replication
- **Connection pooling** (`happybase.ConnectionPool`) for thread-safe concurrent access at 50 threads
- **Full percentile tail latency analysis** (p50, p95, p99, p99.9, p99.99)

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                        Docker Network: hadoop-net                    │
│                                                                      │
│   ┌─────────────┐    ┌────────────────┐    ┌──────────────────────┐ │
│   │  ZooKeeper  │───▶│  HBase Master  │───▶│  HDFS NameNode       │ │
│   │  (Port 2181)│    │  (Port 16010)  │    │  (Port 9870 / 9000)  │ │
│   └─────────────┘    │  RegionServer  │    └──────────────────────┘ │
│                      │  Thrift Server │             │                │
│                      │  (Port 9090)   │    ┌────────┴────────┐      │
│                      └────────────────┘    │                 │      │
│                              ▲             ▼                 ▼      │
│                              │      ┌──────────┐      ┌──────────┐  │
│   ┌──────────────────────┐   │      │DataNode 1│      │DataNode 2│  │
│   │  Python Client       │───┘      └──────────┘      └──────────┘  │
│   │  (happybase via RPC) │                                           │
│   └──────────────────────┘                                           │
└──────────────────────────────────────────────────────────────────────┘
```

### Component Roles

| Component | Image | Role |
|---|---|---|
| **ZooKeeper** | `confluentinc/cp-zookeeper` | Distributed coordination, HBase master election, region location registry |
| **HDFS NameNode** | `bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8` | HDFS metadata management; tracks block locations across DataNodes |
| **HDFS DataNode × 2** | `bde2020/hadoop-datanode:2.0.0-hadoop3.2.1-java8` | Persistent block storage with replication; underpins HBase WAL and HFiles |
| **HBase Master / RegionServer / Thrift** | `dajobe/hbase` | Serves HBase regions; exposes Thrift API on port `9090` for Python client |
| **Python Client** | `happybase` (local) | Issues Put/Get/Scan RPCs via Thrift; manages connection pools for concurrency |

---

## Technology Stack

| Layer | Technology |
|---|---|
| Container Orchestration | Docker Compose 3.8 |
| Distributed Storage | Apache HDFS 3.2.1 |
| NoSQL Database | Apache HBase (dajobe image) |
| Coordination | Apache ZooKeeper |
| Client Library | `happybase` (Python Thrift client) |
| Benchmarking / Analytics | `numpy`, `pandas`, `matplotlib` |
| Automation | PowerShell (`run_all.ps1`) |

---

## Project Structure

```
zoho-hbase-project/
│
├── docker-compose.yml          # 5-node cluster definition
├── hbase-site.xml              # HBase configuration (rootdir, ZK quorum)
├── run_all.ps1                 # One-click automated benchmark runner
├── .gitignore
├── README.md
│
├── scripts/                    # All benchmark and utility Python scripts
│   ├── bulk_write.py           # Batch write benchmark (10k rows, varying batch sizes)
│   ├── massive_telecom_write.py# High-volume ingestion (1M rows, tower_id pre-split keys)
│   ├── random_read.py          # Point-lookup latency benchmark (1k reads, percentile stats)
│   ├── telecom_read.py         # Random read latency on 1M-row telecom dataset
│   ├── telecom_stress_test.py  # Concurrent stress test (1, 10, 50 threads; p99.99 tail latency)
│   ├── range_scan.py           # Sequential range scan throughput benchmark
│   ├── zoho_workload.py        # Baseline CRUD verification workload
│   └── plot_results.py         # Generates performance_charts.png from CSV results
│
├── results/                    # Generated benchmark output (excluded from Git)
│   ├── bulk_write.csv
│   ├── random_read.csv
│   ├── range_scan.csv
│   ├── docker_stats_before.txt
│   ├── docker_stats_after.txt
│   └── performance_charts.png
│
└── docs/                       # Architecture diagrams, screenshots, supplementary docs
```

> **Note:** The `results/` directory is excluded from version control via `.gitignore`. Run the benchmarks locally to regenerate all CSV files and charts.

---

## Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with WSL2 backend on Windows)
- Python 3.8+
- Required Python packages:

```bash
pip install happybase numpy pandas matplotlib
```

### 1. Start the Cluster

```bash
# Pull images and bring up all 5 nodes in detached mode
docker-compose up -d
```

Wait approximately **30–60 seconds** for ZooKeeper, HDFS NameNode, and HBase to reach a healthy state before running any scripts.

```bash
# Monitor container health
docker-compose ps
docker logs hbase-master --tail 20
```

### 2. Verify HBase is Ready

HBase Web UI (Master): [http://localhost:16010](http://localhost:16010)  
HDFS NameNode Web UI: [http://localhost:9870](http://localhost:9870)

### 3. Run Individual Scripts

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

# Generate performance charts from CSV results
python scripts/plot_results.py
```

### 4. Automated Full Suite (Recommended)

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

### 5. Tear Down

```bash
docker-compose down
```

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
- p99 latency
- p99.9 ("three nines") latency
- p99.99 ("four nines") tail latency

---

### `plot_results.py` — Visualization

Generates a 3-panel chart (`results/performance_charts.png`) covering:
1. **Write Throughput vs Batch Size** (bar chart)
2. **Random Read Latency CDF** with p99 marker
3. **Range Scan Speed vs Range Size**

---

## Performance Highlights

> Results measured on a single-machine Docker environment (Windows 11 / WSL2 backend). Production hardware would yield significantly higher throughput.

| Metric | Result |
|---|---|
| **Peak Read Throughput** | ~9,300 reads/sec @ 50 concurrent threads |
| **p99.99 Tail Latency** | < 50 ms |
| **1M-Row Ingestion** | Completed without region hotspot errors |
| **Write Hotspot Mitigation** | Pre-split by `tower_id` prefix — uniform region distribution |
| **Connection Concurrency** | 50-thread pool via `happybase.ConnectionPool` |

### Key Findings

- **Region pre-splitting by `tower_id` eliminates hotspotting.** Without pre-splits, all writes to a monotonically increasing row key would funnel into a single region, creating a write bottleneck. Distributing across 10 tower prefixes ensures balanced region server load.

- **Batch size dramatically impacts write throughput.** Increasing batch size from 100 → 1000 rows reduces network round-trips by 10×, allowing the LSM-tree memstore to absorb writes in larger, more efficient flushes.

- **Sub-50ms p99.99 tail latency at 50 threads** demonstrates that HBase's block cache (LRUBlockCache) effectively absorbs repeated random reads on hot data, keeping even extreme-percentile latencies within SLA bounds appropriate for a near-real-time analytics platform.

---

## Configuration

### `hbase-site.xml`

| Property | Value | Purpose |
|---|---|---|
| `hbase.rootdir` | `hdfs://namenode:9000/hbase` | Stores HBase HFiles and WAL on HDFS |
| `hbase.cluster.distributed` | `true` | Fully-distributed mode (external ZooKeeper) |
| `hbase.zookeeper.quorum` | `zookeeper` | ZooKeeper service hostname within Docker network |

### `docker-compose.yml`

The cluster runs on the isolated `hadoop-net` bridge network. Key exposed ports:

| Port | Service |
|---|---|
| `2181` | ZooKeeper client port |
| `9000` | HDFS RPC |
| `9870` | HDFS NameNode Web UI |
| `9090` | HBase Thrift API (Python client entry point) |
| `16010` | HBase Master Web UI |
| `16030` | HBase RegionServer Web UI |

---

## Results & Artifacts

All benchmark outputs are written to `results/` (git-ignored). To regenerate:

```bash
# Run full suite
.\run_all.ps1

# Or generate charts independently (requires existing CSVs)
python scripts/plot_results.py
```

Generated files:

| File | Description |
|---|---|
| `results/bulk_write.csv` | Write throughput per batch size |
| `results/random_read.csv` | Per-read latency (ms) for 1,000 point lookups |
| `results/range_scan.csv` | Range scan throughput per range size |
| `results/performance_charts.png` | 3-panel visualization of all benchmarks |
| `results/docker_stats_before.txt` | Container resource usage before workloads |
| `results/docker_stats_after.txt` | Container resource usage after workloads |

---

## Design Decisions

### Why HBase over Cassandra or DynamoDB for this workload?

HBase was selected for its native **strong consistency** model (single-master region ownership), tight **HDFS integration** for persistent block-replicated storage, and its **row-key-range-based partitioning** which maps directly to the time-series access pattern of this telemetry pipeline. The pre-split region strategy is a first-class HBase concept.

### Why Reversed Timestamps in Row Keys?

HBase stores rows in lexicographic byte order. A reversed timestamp (`MAX_LONG - current_time`) causes the most recent data to physically sort to the *top* of the region, making latest-N queries a sequential scan rather than a reverse scan — dramatically reducing seek overhead.

### Why `happybase` over the HBase REST API?

`happybase` uses the **Thrift binary protocol**, which is significantly more efficient than the REST API for high-throughput batch operations. It also provides native Python `with` context manager semantics for connection pooling, critical for thread-safe concurrent access.

---

<div align="center">

---

*Developed for Zoho Technical Evaluation 2026*

</div>
