"""Bounded source-to-durable-offset benchmark on a disposable CDC Compose stack."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import time
from uuid import NAMESPACE_URL, uuid5

import psycopg2
from kafka import KafkaAdminClient, KafkaProducer, TopicPartition

from delivery_shared.monitoring_jobs import sample_lag
from delivery_shared.kafka_producer import idempotent_producer_options
from s502_cdc_acceptance import PROD, query, rest, wait_for, create_order, wait_published, snapshot, source
from s502_contract import require, parse_payload, same_json
from s504_contract import classify_records, require_publishers
from s504_cutover_acceptance import NAME, SLOT, TABLE_TOPIC, GROUPS, DLQS, connector_running, watermark
from s701_metrics import latency_summary, throughput, lag_summary

ROOT = Path(__file__).resolve().parents[2]
N = int(os.environ.get("S701_COUNT", "1000"))
GPS = "gps-events"
SERVICES = ("postgres", "kafka", "kafka-connect", "processing-consumer",
            "analytics-consumer", "clickhouse", "scheduled-jobs-core", "scheduled-jobs-analytics")


def guard():
    require(os.environ.get("POSTGRES_DB") == "fleet_s701"
            and os.environ.get("POSTGRES_HOST") == "127.0.0.1"
            and os.environ["KAFKA_BOOTSTRAP_SERVERS"].startswith("127.0.0.1:")
            and os.environ["S502_CONNECT_URL"].startswith("http://127.0.0.1:")
            and re.fullmatch(r"fleet-s701-[0-9a-f]{12}", os.environ.get("FLEET_S701_PROJECT", ""))
            and 1 <= N <= 5000, "Disposable benchmark project and bounded count required")


def connect():
    conn = psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
                            dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"], connect_timeout=10,
                            options="-c statement_timeout=30000")
    conn.autocommit = True
    return conn


def compose(*args, capture=False, active=False):
    guard()
    cmd = ["docker", "compose", "-p", os.environ["FLEET_S701_PROJECT"], "-f", "docker-compose.yml"]
    if active:
        cmd += ["-f", "docker-compose.cdc-active.yml"]
    cmd += ["--env-file", ".env.example", "--profile", "core", "--profile", "cdc", "--profile", "analytics", *args]
    result = subprocess.run(cmd, cwd=ROOT, check=True, capture_output=capture, text=True,
                            encoding="utf-8", errors="replace", timeout=600)
    return result.stdout.strip() if capture else None


def ch(sql, role="analytics"):
    # Static SQL; the password is expanded inside the container.
    output = compose("exec", "-T", "clickhouse", "sh", "-c",
                     f'exec clickhouse-client --user fleet_{role} --password "$CLICKHOUSE_{role.upper()}_PASSWORD" --query "$1"',
                     "sh", sql + " FORMAT JSONEachRow", capture=True)
    return [json.loads(line) for line in output.splitlines() if line]


def observed(admin):
    return {group: lag_summary(sample_lag(admin, TopicPartition, group)) for group in GROUPS}


def caught_up(sample, orders, gps):
    return all(row is not None and row["lag"] == 0
               and row["ends"][PROD] >= orders and row["ends"][GPS] >= gps
               for row in sample.values())


def setup(conn, admin, *, expected_db="fleet_s701", runner=compose):
    """Qualified fresh-stack cutover, also used by the opt-in demonstration."""
    require(query(conn, "SELECT current_database()") == [(expected_db,)], "Wrong database")
    baseline = source(conn, cdc=False)
    require(len(baseline) == 12, "Unexpected historical fixture")
    wait_published(conn)
    cfg = json.loads((ROOT / "infrastructure/cdc/orders-prod-connector.json").read_text())
    require(rest("/connectors") == [], "Expected fresh Connect")
    rest(f"/connectors/{NAME}/config", "PUT", cfg)
    wait_for("connector running", connector_running)
    wait_for("replication slot active", lambda: query(conn,
             "SELECT active FROM pg_replication_slots WHERE slot_name=%s", (SLOT,)) == [(True,)])
    wait_for("heartbeat", lambda: bool(snapshot(TABLE_TOPIC, 1)))
    # Reuse the qualified overlap pattern before entering CDC-only benchmark.
    oid = create_order(conn, 7010000, "9.99")
    sentinel = source(conn, (oid,), cdc=True)
    wait_published(conn)
    expected = {**baseline, **sentinel}
    def overlap():
        copies = classify_records(snapshot(PROD), expected, complete=False)
        return copies if all(copies.get(eid, {}).get("cdc") and copies[eid].get("legacy")
                             for eid in sentinel) else False
    counts = wait_for("overlap", overlap, timeout=180)
    require_publishers(counts, baseline, legacy=True, cdc=False)
    require_publishers(counts, sentinel, legacy=True, cdc=True)
    watermark(conn)
    runner("stop", "db-producer")
    runner("up", "-d", "--no-deps", "db-producer", active=True)
    require("db-producer" not in runner("ps", "--status", "running", "--services", capture=True).splitlines(),
            "Legacy publisher still running")
    runner("up", "-d", "--build", "scheduled-jobs-core", "scheduled-jobs-analytics", active=True)
    wait_for("warm-up drained", lambda: caught_up(observed(admin), 14, 0), timeout=180)
    require(len(source(conn, cdc=False)) == 13, "Unexpected warm-up identities")
    warm = len(snapshot(PROD))
    print(f"[PASS] CDC-only warm-up: 13 logical orders, {warm} records; both groups drained", flush=True)
    return expected, warm


def generate():
    with closing(connect()) as conn:
        # One bulk transaction, each actual PostgreSQL trigger creates a V2 event.
        rows = query(conn, """INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,
          promised_at,pickup_lat,pickup_lon,delivery_lat,delivery_lon)
          SELECT i,1,1,100,'MAD',now()+interval '30 minutes',33.5,-7.5,33.51,-7.51
          FROM generate_series(%s,%s) AS i RETURNING order_id""", (7010001, 7010000+N))
        require(len(rows) == N, "Incomplete order source")
        orders = source(conn, tuple(r[0] for r in rows), cdc=True)
        driver = query(conn, "SELECT min(driver_id) FROM drivers")[0][0]
        produced = query(conn, "SELECT clock_timestamp()")[0][0]
    require(len(orders) == N, "Incomplete Outbox")
    start = produced - timedelta(seconds=N+1)
    expected = {}
    producer = KafkaProducer(bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                             **idempotent_producer_options())
    try:
        jobs = []
        for i in range(N):
            eid = str(uuid5(NAMESPACE_URL, f"fleet-s701-gps/{i}"))
            body = {"event_id": eid, "schema_version": 2, "event_type": "GPS_UPDATE",
                    "driver_id": driver, "latitude": 33.5, "longitude": -7.5,
                    "speed_kmh": 0, "gps_accuracy_m": 8.0,
                    "event_time": (start+timedelta(seconds=i)).isoformat(),
                    "produced_at": produced.isoformat()}
            raw = json.dumps(body, separators=(",", ":")).encode()
            expected[eid] = parse_payload(raw)
            jobs.append(producer.send(GPS, key=str(driver).encode(), value=raw))
        producer.flush(timeout=120)
        for future in jobs:
            future.get(timeout=30)
    finally:
        producer.close(timeout=10)
    print(f"[PASS] source generated {N} orders and {N} GPS, all GPS broker ACKed", flush=True)
    return orders, expected


def resource_sample():
    # Select only containers belonging to the isolated project.
    ids = compose("ps", "--status", "running", "-q", *SERVICES, capture=True).splitlines()
    require(len(ids) == len(SERVICES), "Missing benchmark container")
    output = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                            check=True, capture_output=True, text=True, timeout=30).stdout
    rows = [json.loads(line) for line in output.splitlines() if line.strip()]
    require(len(rows) == len(ids), "Incomplete resource sample")
    return [{key: row[key] for key in ("Name", "CPUPerc", "MemUsage", "MemPerc")} for row in rows]


def campaign(admin, warm):
    lag_samples, resources = [], []
    resources.append({"phase": "before", "containers": resource_sample()})
    with ThreadPoolExecutor(max_workers=1) as executor:
        start = time.monotonic()
        future = executor.submit(generate)
        deadline = start + 360
        while time.monotonic() < deadline:
            if future.done():
                result = future.result()
            sample = observed(admin)
            at = time.monotonic()-start
            lag_samples.append({"seconds": round(at, 3), "groups": sample})
            print(f"[MEASURE] elapsed={at:.2f}s lag=" +
                  str({g: None if row is None else row["lag"] for g, row in sample.items()}), flush=True)
            if future.done() and caught_up(sample, warm+N, N):
                result = future.result()
                elapsed = time.monotonic()-start
                break
            resources.append({"phase": "campaign", "seconds": round(at, 3), "containers": resource_sample()})
            time.sleep(.5)
        else:
            raise RuntimeError("Benchmark drain deadline exceeded")
    resources.append({"phase": "after", "containers": resource_sample()})
    return result, elapsed, lag_samples, resources


def identities_and_latency(conn, warm, orders, gps):
    expected = {**warm, **orders}
    order_records, gps_records = snapshot(PROD), snapshot(GPS)
    counts = classify_records(order_records, expected)
    require_publishers(counts, orders, legacy=False, cdc=True)
    seen = {}
    for record in gps_records:
        body = parse_payload(record.value)
        eid = body["event_id"]
        require(eid in gps and same_json(body, gps[eid])
                and record.key == str(body["driver_id"]).encode(), "GPS Kafka payload or key mismatch")
        seen[eid] = body
    require(set(seen) == set(gps), "GPS identities missing")
    require(not any(snapshot(t) for t in DLQS), "Unexpected DLQ record")
    require(query(conn, "SELECT count(*) FROM invalid_events") == [(0,)], "Unexpected quarantine")
    pg_orders = query(conn, """SELECT event_id, extract(epoch FROM (received_at-produced_at))*1000
                               FROM order_status_history""")
    pg_gps = query(conn, """SELECT event_id, extract(epoch FROM (received_at-produced_at))*1000
                            FROM driver_positions WHERE schema_version=2""")
    processed = query(conn, "SELECT event_id FROM processed_events WHERE consumer_group=%s", (GROUPS[0],))
    require(len(pg_orders) == len(expected) and {r[0] for r in pg_orders} == set(expected),
            "PostgreSQL order history mismatch")
    require(len(pg_gps) == len(gps) and {r[0] for r in pg_gps} == set(gps), "PostgreSQL GPS mismatch")
    require(len(processed) == len(expected)+len(gps) and {r[0] for r in processed} == set(expected)|set(gps),
            "Operational dedup identities mismatch")
    ch_orders = ch("SELECT event_id,dateDiff('millisecond',produced_at,received_at) AS latency FROM raw.order_events FINAL")
    ch_gps = ch("SELECT event_id,dateDiff('millisecond',produced_at,received_at) AS latency FROM raw.gps_events FINAL")
    require(len(ch_orders) == len(expected) and {r["event_id"] for r in ch_orders} == set(expected),
            "ClickHouse order identities mismatch")
    require(len(ch_gps) == len(gps) and {r["event_id"] for r in ch_gps} == set(gps), "ClickHouse GPS identities mismatch")
    def summary(rows, selected):
        return latency_summary([float(v) if v is not None else None for eid, v in rows if eid in selected])
    latency = {
        "orders_pg": summary(pg_orders, orders),
        "gps_pg": summary(pg_gps, gps),
        "orders_ch": summary([(r["event_id"], r["latency"]) for r in ch_orders], orders),
        "gps_ch": summary([(r["event_id"], r["latency"]) for r in ch_gps], gps),
    }
    print("[PASS] source/Kafka/PostgreSQL/ClickHouse identity sets equal, no missing, no DLQ", flush=True)
    return {"orders_total_with_warmup": len(expected), "orders_kafka_physical": len(order_records),
            "gps_logical": len(gps), "gps_kafka_physical": len(gps_records),
            "missing": 0, "dlq": 0, "latency": latency}


def monitoring(conn, after):
    def collected():
        rows = query(conn, """SELECT DISTINCT metric_name,tags->>'consumer_group',tags->>'topic'
          FROM technical.pipeline_metrics WHERE measured_at >= %s AND value IS NOT NULL""", (after,))
        expected = {("messages_written", group, topic) for group in GROUPS for topic in (PROD, GPS)}
        return expected <= set(rows) and all(any(r[0] == metric for r in rows) for metric in
                       ("cdc_connector_running", "cdc_lag_bytes", "cdc_wal_retained_bytes",
                        "clickhouse_insert_duration_ms", "job_execution"))
    wait_for("post-campaign metrics", collected, timeout=120)
    def healthy_cdc():
        rows = query(conn, """SELECT DISTINCT ON (metric_name) metric_name,value
          FROM technical.pipeline_metrics WHERE measured_at >= %s
          AND metric_name IN ('cdc_connector_running','cdc_slot_active','cdc_lag_bytes','cdc_wal_retained_bytes')
          ORDER BY metric_name, measured_at DESC, metric_id DESC""", (after,))
        values = dict(rows)
        return (values.get("cdc_connector_running") == 1 and values.get("cdc_slot_active") == 1
                and all(values.get(k) is not None and values[k] >= 0
                        for k in ("cdc_lag_bytes", "cdc_wal_retained_bytes")))
    wait_for("healthy CDC and measurable WAL metrics", healthy_cdc, timeout=120)
    wait_for("successful metric sync job", lambda: query(conn, """SELECT count(*)>0
      FROM technical.pipeline_metrics WHERE measured_at >= %s AND metric_name='job_execution'
      AND tags->>'job'='analytics_metric_sync' AND tags->>'status'='SUCCESS'""", (after,)) == [(True,)],
      timeout=120)
    def lag_zero():
        rows = query(conn, """SELECT DISTINCT ON (tags->>'consumer_group') tags->>'consumer_group',value
          FROM technical.pipeline_metrics WHERE metric_name='consumer_lag' AND measured_at >= %s
          ORDER BY tags->>'consumer_group', measured_at DESC,metric_id DESC""", (after,))
        return dict(rows) == dict.fromkeys(GROUPS, 0)
    wait_for("scheduler lag zero for both groups", lag_zero, timeout=120)
    rows = query(conn, """SELECT metric_id,metric_name,value FROM technical.pipeline_metrics
           WHERE measured_at >= %s AND metric_name IN ('cdc_connector_running','consumer_lag','clickhouse_insert_duration_ms')
           AND value IS NOT NULL ORDER BY metric_id""", (after,))
    # Verify actual metric synchronization, not just a scheduler status.
    ids = {int(r[0]) for r in rows}
    wait_for("metrics synchronized to ClickHouse", lambda:
             ids <= {int(r["metric_id"]) for r in ch("SELECT metric_id FROM raw.pipeline_metrics FINAL", "sync")},
             timeout=120)
    print("[PASS] real counters, CDC, job, insertion-duration and lag metrics; raw metric sync", flush=True)
    return {"verified_metric_ids": len(ids), "lag_final": {g: 0 for g in GROUPS}}


def main():
    guard()
    with closing(connect()) as conn, closing(KafkaAdminClient(
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"], request_timeout_ms=10000)) as admin:
        warm, offset = setup(conn, admin)
        started = query(conn, "SELECT clock_timestamp()")[0][0]
        (orders, gps), elapsed, samples, resources = campaign(admin, offset)
        watermark(conn)
        wait_for("final drained after CDC watermark", lambda: caught_up(observed(admin), offset+N, N), timeout=120)
        identity = identities_and_latency(conn, warm, orders, gps)
        metrics = monitoring(conn, started)
        peaks = {group: max((sample["groups"][group]["lag"] for sample in samples
                             if sample["groups"][group] is not None), default=None) for group in GROUPS}
        report = {"recorded_at_utc": datetime.now(timezone.utc).isoformat(), "workload": {"orders_created": N, "gps_positions": N, "total_logical": 2*N},
                  "duration_seconds": round(elapsed, 3), "logical_events_per_second": throughput(2*N, elapsed),
                  "identity": identity, "lag_peak_sampled": peaks, "lag_samples": samples,
                  "resource_sample_count": len(resources), "resources": resources, "monitoring": metrics}
        destination = ROOT / "reporting/performance/s701-report.json"
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(report, indent=2)+"\n", encoding="utf-8")
        print(json.dumps({k: v for k, v in report.items() if k not in ("lag_samples", "resources")}, indent=2), flush=True)
        print("S7.01 PERFORMANCE & OBSERVABILITY PASSED", flush=True)


if __name__ == "__main__":
    main()
