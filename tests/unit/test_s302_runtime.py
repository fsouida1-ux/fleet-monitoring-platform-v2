"""Orchestration tests without Kafka or PostgreSQL."""
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

from delivery_shared.retry_policy import InfrastructureUnavailable, RetrySettings
import dlq_runtime


class TestRuntime(unittest.TestCase):
    def setUp(self):
        self.conn = MagicMock()
        self.producer = MagicMock()
        self.process = MagicMock(return_value=True)
        self.health = MagicMock(return_value=True)
        self.message = SimpleNamespace(
            topic="gps-events", partition=1, offset=42, key=b"4", value=b'{"driver_id":4}'
        )
        self.settings = RetrySettings(jitter_ratio=0)
        self.observer = MagicMock()

    def handle(self):
        dlq_runtime.handle_record(
            self.conn, self.producer, self.message, group="ops",
            process=self.process, identify=lambda _: None,
            dependencies_healthy=self.health, wait=lambda _: False,
            settings=self.settings, observer=self.observer,
        )

    @patch.object(dlq_runtime, "persist_pending")
    @patch.object(dlq_runtime, "load_trace", return_value=None)
    def test_valid_record_never_goes_to_dlq(self, load, persist):
        self.handle()
        self.process.assert_called_once()
        self.producer.send.assert_not_called()
        persist.assert_not_called()

    @patch.object(dlq_runtime, "persist_pending")
    @patch.object(dlq_runtime, "load_trace", return_value=None)
    def test_infra_never_creates_dlq_trace(self, load, persist):
        self.process.side_effect = ConnectionError()
        with self.assertRaises(InfrastructureUnavailable):
            self.handle()
        persist.assert_not_called()
        self.producer.send.assert_not_called()

    @patch.object(dlq_runtime, "mark_confirmed")
    @patch.object(dlq_runtime, "publish_envelope")
    @patch.object(dlq_runtime, "persist_pending", return_value=({"error_code": "INVALID_JSON"}, None))
    @patch.object(dlq_runtime, "load_trace", return_value=None)
    def test_invalid_bytes_trace_then_ack_then_confirmation(self, load, persist, send, confirm):
        self.message.value = b"\xff"
        order = MagicMock()
        order.attach_mock(persist, "trace")
        order.attach_mock(send, "send")
        order.attach_mock(confirm, "confirm")
        self.handle()
        self.process.assert_not_called()
        self.assertEqual([c[0] for c in order.mock_calls], ["trace", "send", "confirm"])

    @patch.object(dlq_runtime, "mark_confirmed")
    @patch.object(dlq_runtime, "publish_envelope", side_effect=InfrastructureUnavailable("no ack"))
    @patch.object(dlq_runtime, "load_trace", return_value=({"error_code": "RETRY_EXHAUSTED"}, None))
    def test_pending_trace_skips_business_and_failed_ack_never_confirms(self, load, send, confirm):
        with self.assertRaises(InfrastructureUnavailable):
            self.handle()
        self.process.assert_not_called()
        confirm.assert_not_called()

    @patch.object(dlq_runtime, "publish_envelope")
    @patch.object(dlq_runtime, "load_trace", return_value=({"error_code": "INVALID_JSON"}, "confirmed"))
    def test_already_confirmed_replay_is_complete(self, load, send):
        self.handle()
        self.process.assert_not_called()
        send.assert_not_called()

    @patch.object(dlq_runtime, "mark_confirmed", side_effect=InfrastructureUnavailable("db failed"))
    @patch.object(dlq_runtime, "publish_envelope")
    @patch.object(dlq_runtime, "load_trace", return_value=({"error_code": "INVALID_JSON"}, None))
    def test_ack_before_failed_confirmation_is_not_success(self, load, send, confirm):
        with self.assertRaises(InfrastructureUnavailable):
            self.handle()
        send.assert_called_once()
        confirm.assert_called_once()


    @patch.object(dlq_runtime, "mark_confirmed")
    @patch.object(dlq_runtime, "publish_envelope")
    @patch.object(dlq_runtime, "persist_pending", return_value=({"error_code": "RETRY_EXHAUSTED"}, None))
    @patch.object(dlq_runtime, "load_trace", return_value=None)
    def test_retry_count_and_confirmed_rejection(self, load, persist, send, confirm):
        self.process.side_effect = RuntimeError("event failed")
        self.handle()
        self.assertEqual(self.process.call_count, 4)
        self.assertEqual([c.args for c in self.observer.call_args_list],
                         [("event_retries", "gps-events")]*3+[("messages_rejected", "gps-events")])

    @patch.object(dlq_runtime, "mark_confirmed", side_effect=InfrastructureUnavailable("db failed"))
    @patch.object(dlq_runtime, "publish_envelope")
    @patch.object(dlq_runtime, "load_trace", return_value=({"error_code": "INVALID_JSON"}, None))
    def test_failed_confirmation_does_not_count_rejection(self, load, send, confirm):
        with self.assertRaises(InfrastructureUnavailable):
            self.handle()
        self.observer.assert_not_called()
