"""Threshold evaluation on real PostgreSQL, without five-minute sleeps."""
from datetime import datetime, timedelta, timezone
import psycopg2

from delivery_shared.config import get_postgres_dsn
from delivery_shared.monitoring_jobs import OPS_GROUP
from delivery_shared.pipeline_metrics import emit_metric
from delivery_shared.technical_thresholds import Thresholds, evaluate


def test_thresholds_on_real_measurements():
    conn = psycopg2.connect(get_postgres_dsn())
    now = datetime.now(timezone.utc)
    try:
        with conn.cursor() as cur:
            # The DB is isolated by the CI runner. Rollback all test metrics.
            cur.execute("DELETE FROM technical.pipeline_metrics")
            for i in range(6):
                emit_metric(cur, "consumer_lag", 1001,
                            {"consumer_group": OPS_GROUP, "status": "OK"},
                            measured_at=now-timedelta(seconds=300-i*60))
            for i in range(3):
                emit_metric(cur, "cdc_connector_running", None, {"status": "UNAVAILABLE"},
                            measured_at=now-timedelta(seconds=120-i*60))
            emit_metric(cur, "cdc_wal_retained_bytes", None, {"status": "UNAVAILABLE"}, measured_at=now)
            for i in range(2):
                emit_metric(cur, "job_execution", 1, {"job": "test_job", "status": "FAILED"},
                            measured_at=now-timedelta(seconds=60-i*60))
            emit_metric(cur, "seq_gap", 2, {"order_id": 42}, measured_at=now)
            for _ in range(2):
                evaluate(cur, Thresholds(), now, jobs=("test_job",))
            cur.execute("""SELECT tags->>'code',value,severity FROM technical.pipeline_metrics
                           WHERE metric_name='technical_alert' ORDER BY 1""")
            assert cur.fetchall() == [
                ("CONSUMER_LAG_HIGH", 1001.0, "ALERT"),
                ("JOB_FAILED_TWICE", 2.0, "ALERT"),
                ("ORDER_SEQ_GAP", 2.0, "ALERT"),
            ]
            # Recovery resets the lag and job streak. Explicit CDC failure and
            # excessive WAL trigger only on real numeric measurements.
            later = now + timedelta(seconds=180)
            emit_metric(cur, "consumer_lag", 0, {"consumer_group": OPS_GROUP}, measured_at=later)
            emit_metric(cur, "job_execution", 1, {"job": "test_job", "status": "SUCCESS"}, measured_at=later)
            for i in range(3):
                emit_metric(cur, "cdc_connector_running", 0, {"status": "FAILED"},
                            measured_at=later-timedelta(seconds=120-i*60))
            emit_metric(cur, "cdc_wal_retained_bytes", 1_000_000_001,
                        {"status": "OK"}, measured_at=later)
            evaluate(cur, Thresholds(), later, jobs=("test_job",))
            cur.execute("""SELECT tags->>'code',count(*) FROM technical.pipeline_metrics
                           WHERE metric_name='technical_alert' GROUP BY 1 ORDER BY 1""")
            assert cur.fetchall() == [
                ("CDC_NOT_RUNNING", 1), ("CDC_WAL_HIGH", 1),
                ("CONSUMER_LAG_HIGH", 1), ("JOB_FAILED_TWICE", 1), ("ORDER_SEQ_GAP", 1),
            ]
    finally:
        conn.rollback()
        conn.close()
