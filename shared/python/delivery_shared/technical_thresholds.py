"""Evaluate observed technical measurements; missing or stale data is not zero."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging

from .monitoring_jobs import OPS_GROUP
from .pipeline_metrics import emit_metric

LOG = logging.getLogger(__name__)
CORE_JOBS = ("alert_scan", "consumer_lag", "cdc_collection", "technical_thresholds")


@dataclass(frozen=True)
class Thresholds:
    lag_limit: int = 1000
    lag_seconds: int = 300
    cdc_down_seconds: int = 120
    wal_limit_bytes: int = 1_000_000_000
    lag_interval: int = 60
    cdc_interval: int = 60

    def __post_init__(self):
        if any(type(v) is not int or v <= 0 for v in vars(self).values()):
            raise ValueError("Technical thresholds must be positive integers")


def sustained(rows, now, duration, max_gap, violates):
    """Return latest violating sample only with continuous observed coverage.

    Rows are (metric_id, measured_at, value, tags), sorted by time and ID.
    A missing, stale, normal or unavailable sample breaks coverage.
    """
    since = None
    previous = None
    for row in rows:
        _, at, value, tags = row
        if at > now:
            continue
        if value is None or tags.get("status") == "UNAVAILABLE" or not violates(value):
            since = previous = None
            continue
        if previous is None or (at - previous).total_seconds() > max_gap:
            since = at
        previous = at
        latest = row
    if since is not None and (now - previous).total_seconds() <= max_gap:
        if (previous - since).total_seconds() >= duration:
            return latest, (previous - since).total_seconds()
    return None


def read_series(cur, name, now, duration, max_gap, tags):
    import json
    cur.execute("""SELECT metric_id,measured_at,value,tags
        FROM technical.pipeline_metrics
        WHERE metric_name=%s AND measured_at >= %s AND measured_at <= %s
          AND tags @> %s::jsonb
        ORDER BY measured_at,metric_id""",
        (name, now-timedelta(seconds=duration+max_gap), now, json.dumps(tags)))
    return cur.fetchall()


def alert(cur, code, subject, row, threshold, now, *, duration=None, observed=None):
    metric_id, _, value, _ = row
    if observed is not None:
        value = observed
    tags = {"code": code, "subject": subject, "source_metric_id": metric_id,
            "threshold": threshold}
    if duration is not None:
        tags["observed_duration_seconds"] = duration
    # The scheduler lock serializes evaluation. A replay of the same measured
    # sample is not another alert. A new violating sample may be reported again.
    cur.execute("""SELECT 1 FROM technical.pipeline_metrics
        WHERE metric_name='technical_alert' AND tags->>'code'=%s
          AND tags->>'source_metric_id'=%s LIMIT 1""", (code, str(metric_id)))
    if cur.fetchone() is None:
        emit_metric(cur, "technical_alert", value, tags, "ALERT", now)
        LOG.error("technical_alert code=%s subject=%s value=%s threshold=%s sample=%s",
                  code, subject, value, threshold, metric_id)


def evaluate_lag(cur, settings, now, group):
    gap = 2 * settings.lag_interval
    lag = sustained(read_series(cur, "consumer_lag", now, settings.lag_seconds, gap,
                                {"consumer_group": group}), now, settings.lag_seconds,
                    gap, lambda value: value > settings.lag_limit)
    if lag:
        alert(cur, "CONSUMER_LAG_HIGH", group, lag[0], settings.lag_limit, now, duration=lag[1])

def evaluate_job_failures(cur, now, jobs):
    for job in jobs:
        cur.execute("""SELECT metric_id,measured_at,value,tags FROM technical.pipeline_metrics
            WHERE metric_name='job_execution' AND tags->>'job'=%s
              AND tags->>'status' IN ('SUCCESS','FAILED') AND measured_at<=%s
            ORDER BY measured_at DESC,metric_id DESC LIMIT 2""", (job, now))
        rows = cur.fetchall()
        if len(rows) == 2 and all(row[3]["status"] == "FAILED" for row in rows):
            alert(cur, "JOB_FAILED_TWICE", job, rows[0], 2, now, observed=2)

def evaluate(cur, settings, now=None, jobs=CORE_JOBS):
    now = now or datetime.now(timezone.utc)
    evaluate_lag(cur, settings, now, OPS_GROUP)
    gap = 2 * settings.cdc_interval
    down = sustained(read_series(cur, "cdc_connector_running", now,
                                 settings.cdc_down_seconds, gap, {}), now,
                     settings.cdc_down_seconds, gap, lambda value: value == 0)
    if down:
        alert(cur, "CDC_NOT_RUNNING", "cdc", down[0], settings.cdc_down_seconds, now, duration=down[1], observed=down[1])
    wal = read_series(cur, "cdc_wal_retained_bytes", now, 0, gap, {})
    if wal:
        last = wal[-1]
        if (last[2] is not None and last[3].get("status") != "UNAVAILABLE"
                and last[2] > settings.wal_limit_bytes):
            alert(cur, "CDC_WAL_HIGH", "cdc", last, settings.wal_limit_bytes, now)

    evaluate_job_failures(cur, now, jobs)

    # A gap is a detection event, not a current-state gauge: even if the missing
    # event arrives before this scan, its observation must not be silently lost.
    cur.execute("""SELECT m.metric_id,m.measured_at,m.value,m.tags
        FROM technical.pipeline_metrics m
        WHERE m.metric_name='seq_gap' AND m.value>0 AND m.measured_at<=%s
          AND NOT EXISTS (SELECT 1 FROM technical.pipeline_metrics a
            WHERE a.metric_name='technical_alert' AND a.tags->>'code'='ORDER_SEQ_GAP'
              AND a.tags->>'source_metric_id'=m.metric_id::text)
        ORDER BY m.metric_id LIMIT 1000""", (now,))
    for row in cur.fetchall():
        alert(cur, "ORDER_SEQ_GAP", str(row[3]["order_id"]), row, 0, now)
