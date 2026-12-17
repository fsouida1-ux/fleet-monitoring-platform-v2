"""Deterministic scheduling tests, without Kafka or PostgreSQL."""
from collections import deque
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock

import unittest

from delivery_shared.retry_policy import InfrastructureUnavailable, RetrySettings
from partition_loop import AssignmentTracker, PartitionLoop

A = ("gps-events", 0)
B = ("orders-events", 1)


def record(tp, offset):
    return SimpleNamespace(topic=tp[0], partition=tp[1], offset=offset)


class FakeKafka:
    def __init__(self):
        self.assigned = {A, B}
        self.paused = set()
        self.inbox = deque()
        self.committed = Mock(return_value=4)
        self.seek = Mock()
        self.seek_to_beginning = Mock()
        self.polls = 0
        self.hook = None

    def assignment(self):
        return set(self.assigned)

    def pause(self, tp):
        self.paused.add(tp)

    def resume(self, tp):
        self.paused.remove(tp)

    def poll(self, *, timeout_ms, max_records):
        assert timeout_ms > 0 and max_records == 1
        self.polls += 1
        if self.hook:
            hook, self.hook = self.hook, None
            hook()
        # Simulate Kafka returning at most one message from an unpaused TP.
        for pair in self.inbox:
            tp, msg = pair
            if tp in self.assigned and tp not in self.paused:
                self.inbox.remove(pair)
                return {tp: [msg]}
        return {}


class ControlledExecutor:
    def __init__(self):
        self.jobs = []

    def submit(self, work, message, cancelled):
        future = Future()
        self.jobs.append((message, cancelled, future))
        return future


class TestPartitionLoop(unittest.TestCase):
    def setUp(self):
        self.kafka = FakeKafka()
        self.tracker = AssignmentTracker()
        self.tracker.assigned({A, B})
        self.executor = ControlledExecutor()
        self.commit = Mock()
        self.progress = Mock()
        self.shutdown = Mock()
        self.shutdown.is_requested.return_value = False
        self.now = 0
        self.loop = PartitionLoop(
            self.kafka, self.tracker, self.executor, Mock(), self.commit,
            RetrySettings(), self.shutdown, self.progress,
            clock=lambda: self.now, delay=lambda failures, settings: 2 * failures,
        )

    def add(self, tp, offset):
        msg = record(tp, offset)
        self.kafka.inbox.append((tp, msg))
        return msg

    def finish(self, error=None):
        future = self.executor.jobs[-1][2]
        if error:
            future.set_exception(error)
        else:
            future.set_result(None)

    def test_no_commit_before_durable_result_and_polling_continues(self):
        a = self.add(A, 7)
        self.loop.step()
        self.assertEqual(self.kafka.paused, {A})
        for _ in range(5):
            self.loop.step()
        self.assertEqual(self.kafka.polls, 6)
        self.commit.assert_not_called()
        self.finish()
        self.loop.step()
        self.commit.assert_called_once_with(self.kafka, a)
        self.progress.assert_called_once()
        self.assertNotIn(A, self.kafka.paused)

    def test_outage_stalls_only_failed_partition_then_retries_same_record(self):
        a = self.add(A, 7)
        b = self.add(B, 3)
        a_next = self.add(A, 8)
        self.loop.step()
        self.finish(InfrastructureUnavailable("db"))
        self.loop.step()
        self.assertIs(self.executor.jobs[-1][0], b)
        self.assertIn(A, self.kafka.paused)
        self.commit.assert_not_called()
        self.finish()
        self.loop.step()
        self.commit.assert_called_once_with(self.kafka, b)
        self.assertEqual(len(self.executor.jobs), 2)
        self.now = 2
        self.loop.step()
        self.assertIs(self.executor.jobs[-1][0], a)
        self.finish()
        self.loop.step()
        self.assertNotIn(A, self.kafka.paused)
        self.loop.step()
        self.assertIs(self.executor.jobs[-1][0], a_next)
        self.assertEqual([c.args[1] for c in self.commit.call_args_list], [b, a])

    def test_revoked_late_completion_never_commits(self):
        self.add(A, 9)
        self.loop.step()
        self.tracker.revoked({A})
        self.kafka.assigned.remove(A)
        self.loop.step()
        self.assertTrue(self.executor.jobs[0][1].is_set())
        self.finish()
        self.loop.step()
        self.commit.assert_not_called()
        self.assertNotIn(A, self.loop.pending)

    def test_same_partition_reassigned_old_result_is_fenced(self):
        self.add(A, 9)
        self.loop.step()
        self.tracker.revoked({A})
        self.tracker.assigned({A})
        self.kafka.paused.clear()
        replay = self.add(A, 9)
        self.loop.step()
        self.finish()
        self.loop.step()
        self.commit.assert_not_called()
        self.assertIs(self.executor.jobs[-1][0], replay)
        self.finish()
        self.loop.step()
        self.commit.assert_called_once_with(self.kafka, replay)

    def test_poll_straddles_assignment_rewinds_to_committed(self):
        self.add(A, 9)
        def rebalance():
            self.tracker.revoked({A})
            self.tracker.assigned({A})
        self.kafka.hook = rebalance
        self.loop.step()
        self.kafka.committed.assert_called_once_with(A, timeout_ms=5000)
        self.kafka.seek.assert_called_once_with(A, 4)
        self.assertEqual(self.executor.jobs, [])
        self.commit.assert_not_called()

    def test_poll_straddles_first_assignment_without_commit_rewinds_earliest(self):
        self.add(A, 9)
        self.tracker.revoked({A})
        self.kafka.hook = lambda: self.tracker.assigned({A})
        self.kafka.committed.return_value = None
        self.loop.step()
        self.kafka.seek_to_beginning.assert_called_once_with(A)
        self.commit.assert_not_called()

    def test_commit_failure_does_not_resume_or_dispatch_later_record(self):
        self.add(A, 7)
        self.add(A, 8)
        self.loop.step()
        self.finish()
        self.commit.side_effect = InfrastructureUnavailable("commit")
        with self.assertRaises(InfrastructureUnavailable):
            self.loop.step()
        self.assertIn(A, self.kafka.paused)
        self.assertEqual(len(self.executor.jobs), 1)
        self.progress.assert_not_called()

    def test_shutdown_cancels_pending_and_no_commit(self):
        self.add(A, 3)
        self.loop.step()
        self.finish()
        self.shutdown.is_requested.return_value = True
        self.loop.run()
        self.assertTrue(self.executor.jobs[0][1].is_set())
        self.commit.assert_not_called()

    def test_stale_failure_cannot_delay_new_owner(self):
        self.add(A, 1)
        self.loop.step()
        self.tracker.revoked({A})
        self.tracker.assigned({A})
        self.kafka.paused.clear()
        new = self.add(A, 1)
        self.loop.step()
        self.finish(InfrastructureUnavailable("old generation"))
        self.loop.step()
        self.assertIs(self.executor.jobs[-1][0], new)
        self.assertEqual(self.loop.pending[A].failures, 0)
        self.commit.assert_not_called()


    def test_metrics_observe_read_and_infrastructure_retry_without_early_commit(self):
        observer = Mock()
        self.loop.observer = observer
        message = self.add(A, 7)
        self.loop.step()
        observer.assert_called_once_with("messages_read", "gps-events")
        self.finish(InfrastructureUnavailable("test"))
        self.loop.step()
        self.commit.assert_not_called()
        self.now = 2
        self.loop.step()
        observer.assert_called_with("infrastructure_retries", "gps-events")
        self.finish()
        self.loop.step()
        self.commit.assert_called_once_with(self.kafka, message)
