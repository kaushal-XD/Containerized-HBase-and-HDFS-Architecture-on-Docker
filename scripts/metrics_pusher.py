"""
Pushes HBase benchmark metrics to Prometheus Pushgateway.
Import this in any benchmark script to get live Grafana updates.
"""
from prometheus_client import (
    CollectorRegistry, Gauge, Counter, push_to_gateway
)

PUSHGATEWAY_URL = 'localhost:9091'

def push_write_metrics(job_name, rows_per_sec, batch_size, total_rows):
    registry = CollectorRegistry()
    Gauge('hbase_write_throughput_rows_per_sec',
          'Write throughput in rows/second',
          registry=registry).set(rows_per_sec)
    Gauge('hbase_write_batch_size',
          'Current batch size',
          registry=registry).set(batch_size)
    Gauge('hbase_total_rows_written',
          'Total rows written in session',
          registry=registry).set(total_rows)
    try:
        push_to_gateway(PUSHGATEWAY_URL, job=job_name, registry=registry)
    except Exception as e:
        print(f"[metrics] Push failed (non-fatal): {e}")

def push_read_metrics(job_name, reads_per_sec, p50_ms, p95_ms, p99_ms, p9999_ms, threads):
    registry = CollectorRegistry()
    Gauge('hbase_read_throughput_rps', 'Read throughput', registry=registry).set(reads_per_sec)
    Gauge('hbase_latency_p50_ms', 'p50 read latency ms', registry=registry).set(p50_ms)
    Gauge('hbase_latency_p95_ms', 'p95 read latency ms', registry=registry).set(p95_ms)
    Gauge('hbase_latency_p99_ms', 'p99 read latency ms', registry=registry).set(p99_ms)
    Gauge('hbase_latency_p9999_ms', 'p99.99 read latency ms', registry=registry).set(p9999_ms)
    Gauge('hbase_concurrent_threads', 'Thread concurrency', registry=registry).set(threads)
    try:
        push_to_gateway(PUSHGATEWAY_URL, job=job_name, registry=registry)
    except Exception as e:
        print(f"[metrics] Push failed (non-fatal): {e}")