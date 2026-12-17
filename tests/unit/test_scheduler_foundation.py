import json
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

from delivery_shared.pipeline_metrics import emit_metric
from delivery_shared.scheduler import Job, JobRunner, job_lock_key, run_fixed_rate

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class FakeClock:
    def __init__(self):
        self.tick = 0
        self.stopped = False

    def monotonic(self):
        return self.tick

    def utcnow(self):
        return NOW + timedelta(seconds=self.tick)

    def is_requested(self):
        return self.stopped

    def wait(self, seconds):
        self.tick += seconds
        return self.stopped


class TestMetrics(unittest.TestCase):
    def test_unknown_is_null(self):
        cur = MagicMock()
        emit_metric(cur, "cdc_lag", None, {"status": "UNAVAILABLE"})
        args = cur.execute.call_args.args[1]
        self.assertIsNone(args[1])
        self.assertEqual(json.loads(args[2]), {"status": "UNAVAILABLE"})

    def test_bad_values_are_rejected(self):
        cur = MagicMock()
        for value in (float("nan"), float("inf"), True, "10"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                emit_metric(cur, "test", value)
        cur.execute.assert_not_called()

    def test_bad_tags_and_severity(self):
        for kwargs in ({"tags": []}, {"severity": "UNKNOWN"},
                       {"measured_at": datetime(2026,1,1)}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                emit_metric(MagicMock(), "test", **kwargs)


class TestScheduler(unittest.TestCase):
    def test_lock_key_is_deterministic(self):
        self.assertEqual(job_lock_key("alert_scan"), job_lock_key("alert_scan"))
        self.assertNotEqual(job_lock_key("alert_scan"), job_lock_key("lag"))

    def test_invalid_job(self):
        for value in (0, -1, True, 1.5):
            with self.subTest(value=value), self.assertRaises(ValueError):
                Job("test", value, lambda cur: None)

    def test_busy_lock_skips_without_action(self):
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (False,)
        action = MagicMock()
        result = JobRunner(lambda: conn, clock=lambda: NOW).execute(Job("test", 60, action), NOW)
        self.assertEqual(result, "SKIPPED")
        action.assert_not_called()
        self.assertEqual(json.loads(cur.execute.call_args.args[1][2])["reason"], "LOCK_BUSY")
        conn.commit.assert_called_once()
        conn.close.assert_called_once()

    def test_success_commits_start_then_effect_and_terminal(self):
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (True,)
        action = MagicMock()
        runner = JobRunner(lambda: conn, clock=lambda: NOW, monotonic=lambda: 0)
        self.assertEqual(runner.execute(Job("test",60,action),NOW), "SUCCESS")
        action.assert_called_once_with(cur)
        self.assertEqual(conn.commit.call_count,2)
        self.assertEqual(json.loads(cur.execute.call_args.args[1][2])["status"],"SUCCESS")
        conn.close.assert_called_once()

    def test_action_failure_rolls_back_and_records_error(self):
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = (True,)
        action = MagicMock(side_effect=RuntimeError("sensitive diagnostic"))
        runner = JobRunner(lambda: conn, clock=lambda: NOW, monotonic=lambda: 0)
        self.assertEqual(runner.execute(Job("test",60,action),NOW),"FAILED")
        conn.rollback.assert_called_once()
        args = cur.execute.call_args.args[1]
        self.assertEqual(json.loads(args[2])["status"],"FAILED")
        self.assertEqual(json.loads(args[2])["reason"],"RuntimeError")
        self.assertNotIn("sensitive diagnostic", args[2])

    def test_database_unavailable_does_not_execute_action(self):
        connect = MagicMock(side_effect=ConnectionError())
        action = MagicMock()
        self.assertEqual(JobRunner(connect).execute(Job("test",60,action),NOW),"FAILED")
        action.assert_not_called()

    def test_overrun_skips_fixed_slots_and_resumes_on_grid(self):
        clock = FakeClock()
        calls = []
        job = Job("test",60,lambda cur: None)

        class Runner:
            def execute(self, spec, planned):
                calls.append(("RUN",planned,clock.tick))
                if len(calls)==1:
                    clock.tick += 130
                else:
                    clock.stopped = True

            def skip(self, spec, planned, reason):
                calls.append((reason,planned,clock.tick))

        run_fixed_rate(job,Runner(),clock,clock.monotonic,clock.utcnow)
        self.assertEqual(calls,[
            ("RUN",NOW,0),
            ("OVERRUN",NOW+timedelta(seconds=60),130),
            ("OVERRUN",NOW+timedelta(seconds=120),130),
            ("RUN",NOW+timedelta(seconds=180),180),
        ])
