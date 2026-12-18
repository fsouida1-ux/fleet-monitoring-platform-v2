"""Fixed-rate independent job loops and PostgreSQL-backed execution audit."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import logging
import math
import time
from threading import Thread
from typing import Callable

from .pipeline_metrics import emit_metric

LOG = logging.getLogger(__name__)
LOCK_NAMESPACE = 305


def utcnow():
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Job:
    name: str
    interval_seconds: int
    action: Callable

    def __post_init__(self):
        if not self.name.strip() or (type(self.interval_seconds) is not int or
                                     self.interval_seconds <= 0):
            raise ValueError("job requires a name and positive integer interval")
        if not callable(self.action):
            raise ValueError("job action must be callable")


def job_lock_key(name):
    """Independent of Python hash randomization across processes."""
    return int.from_bytes(sha256(name.encode("utf-8")).digest()[:4], "big", signed=True)


def execution_tags(job, planned_at, status, started_at=None, finished_at=None, reason=None):
    tags = dict(job=job.name, status=status, planned_at=planned_at.isoformat(),
                started_at=started_at.isoformat() if started_at else None,
                finished_at=finished_at.isoformat() if finished_at else None)
    if reason is not None:
        tags["reason"] = reason
    return tags


class JobRunner:
    """Hold a session advisory lock on the same connection used by a job.

    Actions receive a cursor and must not commit or rollback. PostgreSQL writes
    and terminal metric commit together. External writes must be replay-safe:
    their durability is independent of the PostgreSQL audit. This lock is not
    a distributed fencing token; use a single analytics scheduler instance.
    """
    def __init__(self, connect, clock=utcnow, monotonic=time.monotonic):
        self.connect = connect
        self.clock = clock
        self.monotonic = monotonic

    def _terminal(self, conn, job, planned_at, status, *, started=None,
                  duration=None, reason=None):
        with conn.cursor() as cur:
            emit_metric(cur, "job_execution", duration,
                        execution_tags(job, planned_at, status, started,
                                       self.clock(), reason),
                        "INFO" if status == "SUCCESS" else
                        "WARNING" if status == "SKIPPED" else "ERROR")
        conn.commit()

    def skip(self, job, planned_at, reason="OVERRUN"):
        LOG.warning("job=%s planned_at=%s status=SKIPPED reason=%s",
                    job.name, planned_at.isoformat(), reason)
        conn = None
        try:
            conn = self.connect()
            self._terminal(conn, job, planned_at, "SKIPPED", reason=reason)
        except Exception as exc:
            LOG.error("job=%s skipped audit unavailable error_type=%s",
                      job.name, type(exc).__name__)
        finally:
            if conn is not None:
                conn.close()

    def execute(self, job, planned_at):
        conn = None
        started = None
        start_tick = None
        try:
            conn = self.connect()
            with conn.cursor() as cur:
                cur.execute("SELECT pg_try_advisory_lock(%s,%s)",
                            (LOCK_NAMESPACE, job_lock_key(job.name)))
                acquired = cur.fetchone()[0]
            if not acquired:
                self._terminal(conn, job, planned_at, "SKIPPED", reason="LOCK_BUSY")
                LOG.warning("job=%s status=SKIPPED reason=LOCK_BUSY", job.name)
                return "SKIPPED"
            started = self.clock()
            start_tick = self.monotonic()
            with conn.cursor() as cur:
                emit_metric(cur, "job_started", None,
                            execution_tags(job, planned_at, "RUNNING", started))
            conn.commit()  # session lock survives; interrupted runs remain visible

            with conn.cursor() as cur:
                job.action(cur)
            self._terminal(conn, job, planned_at, "SUCCESS", started=started,
                           duration=max(0.0, self.monotonic()-start_tick))
            LOG.info("job=%s status=SUCCESS", job.name)
            return "SUCCESS"
        except Exception as exc:
            # Log the type, not connection strings or potentially sensitive payloads.
            LOG.error("job=%s status=FAILED error_type=%s", job.name, type(exc).__name__)
            if conn is not None:
                try:
                    conn.rollback()
                    self._terminal(conn, job, planned_at, "FAILED", started=started,
                                   duration=(max(0.0, self.monotonic()-start_tick)
                                             if start_tick is not None else None),
                                   reason=type(exc).__name__)
                except Exception as audit_exc:
                    LOG.error("job=%s failure audit unavailable error_type=%s",
                              job.name, type(audit_exc).__name__)
            return "FAILED"
        finally:
            if conn is not None:
                conn.close()  # releases the session advisory lock


def run_fixed_rate(job, runner, shutdown, monotonic=time.monotonic, clock=utcnow):
    """Each job owns a loop, so an overrun cannot delay another job's schedule.

    First slot runs immediately. Slots crossed during execution are recorded as
    SKIPPED, not replayed or silently shifted. Monotonic time controls cadence;
    UTC planned_at is anchored at startup.
    """
    interval = job.interval_seconds
    step = timedelta(seconds=interval)
    due = monotonic()
    planned = clock()
    while not shutdown.is_requested():
        # A delay of at least one whole interval before dispatch is a missed slot.
        missed = max(0, math.floor((monotonic()-due)/interval))
        for _ in range(missed):
            runner.skip(job, planned, "DISPATCH_DELAY")
            due += interval
            planned += step
        if shutdown.wait(max(0.0, due-monotonic())):
            break
        runner.execute(job, planned)
        due += interval
        planned += step
        # Snapshot once: recording skipped slots cannot extend this loop forever.
        finished = monotonic()
        while due < finished:
            runner.skip(job, planned, "OVERRUN")
            due += interval
            planned += step


def run_jobs(jobs, runner, shutdown):
    """One non-daemon thread per job, with cooperative shutdown and join."""
    jobs = tuple(jobs)
    if len({job.name for job in jobs}) != len(jobs):
        raise ValueError("duplicate job name")
    workers = [Thread(target=run_fixed_rate, args=(job, runner, shutdown),
                      name=f"job-{job.name}") for job in jobs]
    for worker in workers:
        worker.start()
    try:
        for worker in workers:
            worker.join()
    finally:
        shutdown.request_stop()
        for worker in workers:
            worker.join()
