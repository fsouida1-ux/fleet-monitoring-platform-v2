"""Prove automatic scheduling against isolated PostgreSQL, Kafka and ClickHouse."""
from datetime import timedelta
import os
import time

import psycopg2
from kafka import KafkaProducer, KafkaConsumer, TopicPartition

from delivery_shared.alerts import _open, _resolve
from delivery_shared.config import get_postgres_dsn
from delivery_shared.monitoring_jobs import ANALYTICS_GROUP
from delivery_shared.analytics_jobs import ANALYTICS_JOBS
from s403_marts_acceptance import check, ch, orders, order, A


def wait(description, predicate, timeout=120):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if predicate():
            print("PASS: " + description, flush=True)
            return
        time.sleep(1)
    raise RuntimeError("Timeout: " + description)


def main():
    check(os.environ.get("S403_ISOLATED") == "1"
          and os.environ["POSTGRES_DB"] == "fleet_s403_jobs", "Disposable stack required")
    pg = psycopg2.connect(get_postgres_dsn(), connect_timeout=5)
    analytics, sync, bi = ch("analytics"), ch("sync"), ch("bi")
    consumer = producer = None
    try:
        with pg.cursor() as cur:
            cur.execute("INSERT INTO drivers(name) VALUES ('s403 jobs') RETURNING driver_id")
            driver = cur.fetchone()[0]
            cur.execute("SELECT clock_timestamp()")
            at = cur.fetchone()[0] - timedelta(seconds=10)
            check(_open(cur, "ANOMALOUS_SPEED", str(A), driver, None, at, at, "TEST", {}),
                  "Expected open alert")
            check(_resolve(cur, str(A), at + timedelta(seconds=2), "TEST"), "Expected resolve")
            cur.execute("""INSERT INTO technical.pipeline_metrics(metric_name,measured_at,value,tags,severity)
                VALUES ('s403_jobs_probe',clock_timestamp(),42,'{}'::jsonb,'INFO') RETURNING metric_id""")
            metric_id = cur.fetchone()[0]
        pg.commit()
        pg.autocommit = True
        orders(analytics, [order(77, "s403-jobs-77", 1, 0, "CREATED")])

        # The analytics consumer is deliberately absent. Create its group offset
        # and a real pending record, then advance the offset in the disposable topic.
        tp = TopicPartition("gps-events", 0)
        consumer = KafkaConsumer(bootstrap_servers="kafka:19092", group_id=ANALYTICS_GROUP,
                                 enable_auto_commit=False, auto_offset_reset="earliest")
        consumer.assign([tp])
        consumer.seek_to_beginning(tp)
        check(consumer.position(tp) == 0, "Unexpected nonempty fixture partition")
        consumer.commit()
        producer = KafkaProducer(bootstrap_servers="kafka:19092", acks="all")
        producer.send(tp.topic, partition=tp.partition, value=b"s403-lag-probe").get(timeout=15)

        def lag_is(expected):
            with pg.cursor() as cur:
                cur.execute("""SELECT value, tags->>'status' FROM technical.pipeline_metrics
                    WHERE metric_name='consumer_lag' AND tags->>'consumer_group'=%s
                    ORDER BY measured_at DESC,metric_id DESC LIMIT 1""", (ANALYTICS_GROUP,))
                return cur.fetchone() == (expected, "OK")

        wait("analytics consumer lag = 1", lambda: lag_is(1))
        consumer.seek(tp, 1)
        consumer.commit()
        wait("analytics consumer lag = 0", lambda: lag_is(0))

        wait("automatic alert and metric synchronization", lambda:
             sync.query(f"SELECT count() FROM raw.pipeline_metrics FINAL WHERE metric_id={metric_id}").result_rows == [(1,)]
             and sync.query(f"SELECT count() FROM raw.alert_events FINAL WHERE alert_id='{A}'").result_rows == [(2,)])
        wait("automatic driver and date dimensions", lambda:
             bi.query(f"SELECT name FROM marts.v_dim_driver WHERE driver_id={driver}").result_rows == [("s403 jobs",)]
             and bi.query("SELECT count() FROM marts.dim_date").result_rows[0][0] > 0)
        wait("automatic delivery and alert publication", lambda:
             bi.query("SELECT status FROM marts.fact_deliveries WHERE order_id=77").result_rows == [("CREATED",)]
             and bi.query(f"SELECT status,duration_seconds FROM marts.fact_alerts WHERE alert_id='{A}'").result_rows == [("RESOLVED", 2.0)])

        def repeated():
            with pg.cursor() as cur:
                cur.execute("""SELECT tags->>'job', count(*) FROM technical.pipeline_metrics
                    WHERE metric_name='job_execution' AND tags->>'status'='SUCCESS'
                    GROUP BY tags->>'job'""")
                counts = dict(cur.fetchall())
            return all(counts.get(job, 0) >= 2 for job in ANALYTICS_JOBS)

        wait("all configured jobs audited successfully in at least two cycles", repeated)
        orders(analytics, [order(77, "s403-jobs-77-2", 2, 1, "ASSIGNED")])
        wait("new source event published by next scheduled rebuild", lambda:
             bi.query("SELECT status FROM marts.fact_deliveries WHERE order_id=77").result_rows == [("ASSIGNED",)])
        print("S4.03 ANALYTICS JOBS ACCEPTANCE PASSED", flush=True)
    finally:
        if consumer is not None:
            consumer.close()
        if producer is not None:
            producer.close()
        for client in (analytics, sync, bi):
            client.close()
        pg.close()


if __name__ == "__main__":
    main()
