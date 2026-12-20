"""Schedule independent, replay-safe analytics jobs; one client per execution."""
from dataclasses import dataclass
from datetime import datetime, timezone
import logging
import os
import time
from threading import Lock

from .analytics_quality import check_quality
from .gps_marts import rebuild_recent, rebuild_late_days, rebuild_all
from .reconciliation import measure_freshness, reconcile

from .monitoring_jobs import ANALYTICS_GROUP, collect_lag
from .publish_marts import ALERTS as ALERT_MART, DELIVERIES, rebuild_mart
from .scheduler import Job, LOCK_NAMESPACE, job_lock_key
from .sync_dimensions import DIMENSIONS, reload_dimension, reload_dates
from .sync_raw import ALERTS, METRICS, sync_stream
from .technical_thresholds import evaluate_lag, evaluate_job_failures

LOG = logging.getLogger(__name__)
ANALYTICS_JOBS = (
    "analytics_alert_sync", "analytics_metric_sync", "analytics_dimensions",
    "analytics_deliveries_mart", "analytics_alerts_mart", "analytics_lag",
    "analytics_thresholds",
    "analytics_gps_mart", "analytics_gps_late_days", "analytics_reconciliation",
)


@dataclass(frozen=True)
class AnalyticsIntervals:
    sync: int = 60
    dimensions: int = 300
    marts: int = 300
    gps_late: int = 86400
    reconciliation: int = 900

    def __post_init__(self):
        if any(type(v) is not int or v <= 0 for v in vars(self).values()):
            raise ValueError("Analytics job intervals must be positive integers")

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        return cls(int(env.get("ANALYTICS_SYNC_INTERVAL_SECONDS", "60")),
                   int(env.get("ANALYTICS_DIMENSIONS_INTERVAL_SECONDS", "300")),
                   int(env.get("ANALYTICS_MARTS_INTERVAL_SECONDS", "300")),
                   int(env.get("ANALYTICS_GPS_LATE_INTERVAL_SECONDS", "86400")),
                   int(env.get("ANALYTICS_RECONCILIATION_INTERVAL_SECONDS", "900")))


# Distinct from the job-specific session locks; all GPS modes share this key.
GPS_WRITER_LOCK = job_lock_key("analytics_gps_writer")


def gps_publication(cur, client, rebuild):
    # Kept until JobRunner commits/rolls back, including audit and quality.
    # Within one scheduler, a Python mutex avoids competing at PG lock_timeout.
    # Across processes, PG arbitrates; a timeout fails safely before staging.
    cur.execute("SELECT pg_advisory_xact_lock(%s,%s)", (LOCK_NAMESPACE, GPS_WRITER_LOCK))
    result = rebuild(client, datetime.now(timezone.utc))
    now = datetime.now(timezone.utc)
    check_quality(cur, client, now, scope="gps")
    measure_freshness(cur, client, now, streams=("gps",))
    LOG.info("gps mode=%s rows=%s days=%s", result.mode, result.rows_written, len(result.days))
    return result


def full_gps_job(client_factory):
    def action(cur):
        client = client_factory()
        try:
            gps_publication(cur, client, rebuild_all)
        finally:
            client.close()
    return Job("analytics_gps_full", 86400, action)


def build_jobs(client_factory, bootstrap, intervals, sync_settings, thresholds,
               threshold_interval):
    gps_mutex = Lock()

    def with_client(action):
        def run(cur):
            client = client_factory()
            try:
                return action(cur, client)
            finally:
                client.close()
        return run

    def sync(cur, client, stream):
        result = sync_stream(cur, client, stream, sync_settings)
        LOG.info("target=%s rows=%s batches=%s", stream.target,
                 result.rows_written, result.batches_written)

    def dimensions(cur, client):
        for spec in DIMENSIONS:
            rows = reload_dimension(cur, client, spec)
            LOG.info("dimension=%s rows=%s", spec.table, rows)
        LOG.info("dimension=dim_date rows=%s", reload_dates(client))
        check_quality(cur, client, datetime.now(timezone.utc), scope="date")

    def mart(cur, client, spec):
        started = time.monotonic()
        try:
            rows = rebuild_mart(client, spec)
            LOG.info("mart=%s published_rows=%s", spec.name, rows)
            now = datetime.now(timezone.utc)
            check_quality(cur, client, now, scope="delivery" if spec is DELIVERIES else "alert")
            if spec is DELIVERIES:
                measure_freshness(cur, client, now, streams=("orders",))
        finally:
            elapsed = time.monotonic() - started
            if elapsed >= intervals.marts / 2:
                LOG.warning("mart=%s seconds=%.3f interval=%s; increase interval or use incremental rebuild",
                            spec.name, elapsed, intervals.marts)

    def gps(cur, client, rebuild):
        # Wait instead of skipping the daily run when both jobs start together.
        with gps_mutex:
            return gps_publication(cur, client, rebuild)

    def evaluate(cur):
        now = datetime.now(timezone.utc)
        evaluate_lag(cur, thresholds, now, ANALYTICS_GROUP)
        evaluate_job_failures(cur, now, ANALYTICS_JOBS)

    return (
        Job(ANALYTICS_JOBS[0], intervals.sync, with_client(lambda cur, ch: sync(cur, ch, ALERTS))),
        Job(ANALYTICS_JOBS[1], intervals.sync, with_client(lambda cur, ch: sync(cur, ch, METRICS))),
        Job(ANALYTICS_JOBS[2], intervals.dimensions, with_client(dimensions)),
        Job(ANALYTICS_JOBS[3], intervals.marts, with_client(lambda cur, ch: mart(cur, ch, DELIVERIES))),
        Job(ANALYTICS_JOBS[4], intervals.marts, with_client(lambda cur, ch: mart(cur, ch, ALERT_MART))),
        Job(ANALYTICS_JOBS[5], thresholds.lag_interval,
            lambda cur: collect_lag(cur, bootstrap, ANALYTICS_GROUP)),
        Job(ANALYTICS_JOBS[6], threshold_interval, evaluate),
        Job(ANALYTICS_JOBS[7], intervals.marts, with_client(lambda cur, ch: gps(cur, ch, rebuild_recent))),
        Job(ANALYTICS_JOBS[8], intervals.gps_late, with_client(lambda cur, ch: gps(cur, ch, rebuild_late_days))),
        Job(ANALYTICS_JOBS[9], intervals.reconciliation,
            with_client(lambda cur, ch: reconcile(cur, ch, mart_interval=intervals.marts))),
    )
