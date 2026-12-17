"""Actual PostgreSQL lock, transaction rollback and append-only run history."""
from datetime import datetime, timezone
from uuid import uuid4
from threading import Event, Thread

import psycopg2
from delivery_shared.config import get_postgres_dsn
from delivery_shared.pipeline_metrics import emit_metric
from delivery_shared.scheduler import Job, JobRunner


def connect():
    return psycopg2.connect(get_postgres_dsn(), connect_timeout=5)


def test_job_outcomes_and_cross_session_no_overlap():
    name = "s305-" + uuid4().hex
    planned = datetime.now(timezone.utc)
    entered = Event()
    release = Event()
    results = []
    second_action = []
    observer = connect()
    observer.autocommit = True

    def slow(cur):
        emit_metric(cur,"test_job_effect",1,{"job":name})
        entered.set()
        if not release.wait(10):
            raise TimeoutError("test barrier")

    def fail(cur):
        emit_metric(cur,"test_job_effect",2,{"job":name})
        raise ValueError("simulated")

    runner = JobRunner(connect)
    first = Thread(target=lambda: results.append(runner.execute(Job(name,60,slow),planned)))
    try:
        first.start()
        assert entered.wait(5)
        try:
            assert runner.execute(Job(name,60,lambda cur: second_action.append(True)),planned) == "SKIPPED"
            assert second_action == []
        finally:
            release.set()
        first.join(10)
        assert not first.is_alive()
        assert results == ["SUCCESS"]
        assert runner.execute(Job(name,60,fail),planned) == "FAILED"
        with observer.cursor() as cur:
            cur.execute("""SELECT value FROM technical.pipeline_metrics
                WHERE metric_name='test_job_effect' AND tags->>'job'=%s""",(name,))
            assert cur.fetchall() == [(1.0,)]
            cur.execute("""SELECT tags->>'status',tags->>'reason',tags->>'started_at',
                tags->>'finished_at' FROM technical.pipeline_metrics
                WHERE metric_name='job_execution' AND tags->>'job'=%s
                ORDER BY metric_id""",(name,))
            rows = cur.fetchall()
            assert [row[:2] for row in rows] == [
                ("SKIPPED","LOCK_BUSY"),("SUCCESS",None),("FAILED","ValueError")]
            assert rows[0][2] is None and rows[0][3] is not None
            assert all(row[2] and row[3] for row in rows[1:])
            cur.execute("""SELECT count(*) FROM technical.pipeline_metrics
                WHERE metric_name='job_started' AND tags->>'job'=%s""",(name,))
            assert cur.fetchone()[0] == 2
    finally:
        release.set()
        first.join(15)
        with observer.cursor() as cur:
            cur.execute("DELETE FROM technical.pipeline_metrics WHERE tags->>'job'=%s",(name,))
        observer.close()
