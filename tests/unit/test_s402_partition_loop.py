"""Deterministic analytics scheduler and monitoring tests without brokers."""
from collections import namedtuple
from concurrent.futures import Future
from datetime import datetime, timezone
import json
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, Mock

from analytics_batch import BatchResult, BatchSettings
from analytics_partition_loop import AnalyticsPartitionLoop
from delivery_shared.assignment_tracker import AssignmentTracker
from delivery_shared.consumer_metrics import ConsumerMetrics
from delivery_shared.retry_policy import InfrastructureUnavailable, RetrySettings
from delivery_shared.shutdown import ShutdownController

TP = namedtuple("TP", "topic partition")
A = TP("gps-events", 0)
B = TP("orders-events", 1)
STAMP = datetime(2026, 1, 1, tzinfo=timezone.utc)


def msg(tp, offset):
    return SimpleNamespace(topic=tp.topic, partition=tp.partition, offset=offset,
                           key=b"1", value=b"{}")


class FakeKafka:
    def __init__(self):
        self.assigned = {A, B}
        self.paused = set()
        self.next = {}
        self.hook = None
        self.poll_limits = []
        self.committed = Mock(return_value=4)
        self.seek = Mock()
        self.seek_to_beginning = Mock()

    def assignment(self):
        return set(self.assigned)

    def pause(self, tp):
        self.paused.add(tp)

    def resume(self, tp):
        self.paused.remove(tp)

    def poll(self, *, timeout_ms, max_records):
        self.poll_limits.append(max_records)
        if self.hook:
            hook, self.hook = self.hook, None
            hook()
        records, self.next = self.next, {}
        return records


class FakeExecutor:
    def __init__(self):
        self.jobs = []

    def submit(self, work, batch, cancelled):
        future = Future()
        self.jobs.append((batch, cancelled, future))
        return future


class AnalyticsLoopTests(unittest.TestCase):
    def setUp(self):
        self.kafka = FakeKafka()
        self.tracker = AssignmentTracker()
        self.tracker.assigned([A, B])
        self.executor = FakeExecutor()
        self.shutdown = ShutdownController()
        self.commit = Mock()
        self.progress = Mock()
        self.now = 0.0
        self.loop = AnalyticsPartitionLoop(
            self.kafka, self.tracker, self.executor, Mock(), self.commit,
            BatchSettings(3, 1), RetrySettings(jitter_ratio=0), self.shutdown, self.progress,
            clock=lambda: self.now, utc_now=lambda: STAMP, delay=lambda n, _: n,
        )

    def poll(self, tp, *offsets):
        self.kafka.next = {tp: [msg(tp, offset) for offset in offsets]}
        self.loop.step()

    def finish(self, index=-1, *, rejected=0):
        batch, _, future = self.executor.jobs[index]
        future.set_result(BatchResult(len(batch.records)-rejected, rejected, batch.next_offset))

    def test_full_batch_pauses_then_exact_offset_commit(self):
        self.poll(A, 5, 6, 7)
        self.assertIn(A, self.kafka.paused)
        self.assertEqual(len(self.executor.jobs), 1)
        self.commit.assert_not_called()
        self.finish(rejected=1)
        self.loop.step()
        self.commit.assert_called_once_with(self.kafka, A, 8)
        self.assertNotIn(A, self.kafka.paused)
        self.assertTrue(self.progress.called)

    def test_age_flush_and_capacity_limit(self):
        self.poll(A, 5, 6)
        self.assertEqual(self.executor.jobs, [])
        self.now = .9
        self.loop.step()
        self.assertEqual(self.kafka.poll_limits[-1], 1)
        self.assertEqual(self.executor.jobs, [])
        self.now = 1
        self.loop.step()
        self.assertEqual(len(self.executor.jobs[0][0].records), 2)
        self.assertIn(A, self.kafka.paused)

    def test_failure_pauses_only_affected_partition_and_retries_later(self):
        self.poll(A, 0, 1, 2)
        self.executor.jobs[0][2].set_exception(InfrastructureUnavailable("down"))
        self.poll(B, 0, 1, 2)
        self.assertIn(A, self.kafka.paused)
        self.assertIn(B, self.kafka.paused)
        self.assertEqual(self.executor.jobs[1][0].topic, B.topic)
        self.commit.assert_not_called()
        self.finish(1)
        self.loop.step()
        self.commit.assert_called_once_with(self.kafka, B, 3)
        self.assertNotIn(B, self.kafka.paused)
        self.assertEqual(len(self.executor.jobs), 2)
        self.now = 1
        self.loop.step()
        self.assertIs(self.executor.jobs[0][0], self.executor.jobs[2][0])
        self.finish(2)
        self.loop.step()
        self.assertEqual(self.commit.call_args.args, (self.kafka, A, 3))

    def test_revoke_buffered_unsealed_records(self):
        self.poll(A, 0)
        self.tracker.revoked([A])
        self.kafka.assigned.remove(A)
        self.now = 2
        self.loop.step()
        self.assertNotIn(A, self.loop.pending)
        self.assertEqual(self.executor.jobs, [])
        self.commit.assert_not_called()

    def test_revoke_active_result_never_commits(self):
        self.poll(A, 0, 1, 2)
        self.tracker.revoked([A])
        self.kafka.assigned.remove(A)
        self.finish()
        self.loop.step()
        self.assertTrue(self.executor.jobs[0][1].is_set())
        self.commit.assert_not_called()
        self.assertNotIn(A, self.loop.pending)

    def test_assignment_change_during_poll_rewinds(self):
        def rebalance():
            self.tracker.revoked([A])
            self.tracker.assigned([A])
        self.kafka.hook = rebalance
        self.poll(A, 9)
        self.kafka.seek.assert_called_once_with(A, 4)
        self.assertNotIn(A, self.loop.pending)
        self.commit.assert_not_called()

    def test_first_assignment_without_commit_rewinds_to_beginning(self):
        self.kafka.committed.return_value = None
        self.tracker.revoked([A])
        self.kafka.hook = lambda: self.tracker.assigned([A])
        self.poll(A, 4)
        self.kafka.seek_to_beginning.assert_called_once_with(A)

    def test_new_owner_never_commits_old_batch(self):
        self.poll(A, 0, 1, 2)
        old = self.executor.jobs[0]
        self.tracker.revoked([A])
        self.tracker.assigned([A])
        self.kafka.paused.clear()
        self.finish()
        self.poll(A, 3, 4, 5)
        self.assertTrue(old[1].is_set())
        self.commit.assert_not_called()
        self.assertEqual(len(self.executor.jobs), 2)
        self.finish()
        self.loop.step()
        self.commit.assert_called_once_with(self.kafka, A, 6)

    def test_failed_commit_no_resume(self):
        self.poll(A, 0, 1, 2)
        self.finish()
        self.commit.side_effect = RuntimeError("broker rejected commit")
        with self.assertRaises(RuntimeError):
            self.loop.step()
        self.assertIn(A, self.kafka.paused)
        self.progress.assert_not_called()

    def test_shutdown_after_write_never_commits(self):
        self.poll(A, 0, 1, 2)
        self.finish()
        self.shutdown.request_stop()
        self.loop.step()
        self.commit.assert_not_called()
        self.loop.cancel()

    def test_incomplete_result_never_commits(self):
        self.poll(A, 0, 1, 2)
        self.executor.jobs[0][2].set_result(BatchResult(1, 0, 3))
        with self.assertRaises(InfrastructureUnavailable):
            self.loop.step()
        self.commit.assert_not_called()

    def test_unexpected_poll_of_paused_partition_fails_closed(self):
        self.poll(A, 0, 1, 2)
        with self.assertRaises(InfrastructureUnavailable):
            self.poll(A, 3)
        self.commit.assert_not_called()

    def test_unexpected_poll_exceeds_limit(self):
        self.poll(A, 0, 1)
        with self.assertRaises(InfrastructureUnavailable):
            self.poll(A, 2, 3)
        self.commit.assert_not_called()


class DurationMetricsTests(unittest.TestCase):
    def test_window_aggregated_without_io_until_flush(self):
        conn = MagicMock()
        metrics = ConsumerMetrics(Mock(return_value=conn), "delivery-analytics-group")
        metrics.observe_duration("gps-events", 10, 100)
        metrics.observe_duration("gps-events", 20, 40)
        metrics.connect.assert_not_called()
        self.assertTrue(metrics.flush())
        args = conn.cursor.return_value.__enter__.return_value.execute.call_args.args[1]
        self.assertEqual((args[0], args[1]), ("clickhouse_insert_duration_ms", 15))
        tags = json.loads(args[2])
        self.assertEqual((tags["insert_count"], tags["rows_written"], tags["max_duration_ms"]),
                         (2, 140, 20))
        self.assertTrue(metrics.flush())
        metrics.connect.assert_called_once()

    def test_duration_rejects_invalid_values(self):
        metrics = ConsumerMetrics(Mock(), "delivery-analytics-group")
        for data in [("session", 1, 1), ("gps-events", -1, 1),
                     ("gps-events", float("nan"), 1), ("gps-events", 1, 0)]:
            with self.subTest(data=data), self.assertRaises(ValueError):
                metrics.observe_duration(*data)
