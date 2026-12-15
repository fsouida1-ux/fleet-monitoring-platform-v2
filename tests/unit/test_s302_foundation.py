"""Pure S3.02 tests (also runnable with standard-library unittest)."""
import base64
from datetime import datetime, timezone
import json
import unittest
from unittest.mock import MagicMock

from delivery_shared.dlq import (
    SourceRecord, build_envelope, decode_record, dlq_key, dlq_topic, publish_dlq,
)
from delivery_shared.retry_policy import (
    InfrastructureUnavailable, PermanentEventError, ProcessingStopped,
    Rejection, RetrySettings, infrastructure_delay, process_with_retry,
)


class TestRetry(unittest.TestCase):
    def setup_policy(self, effects, healthy=True):
        self.operation = MagicMock(side_effect=effects)
        self.rollback = MagicMock()
        self.health = MagicMock(return_value=healthy)
        self.wait = MagicMock(return_value=False)

    def run_policy(self):
        return process_with_retry(
            self.operation, rollback=self.rollback, dependencies_healthy=self.health,
            wait=self.wait, random_value=lambda: 0,
        )

    def test_permanent_no_retry(self):
        self.setup_policy([PermanentEventError("INVALID_JSON", "bad JSON")])
        self.assertEqual(self.run_policy(), Rejection("INVALID_JSON", "bad JSON", 1))
        self.wait.assert_not_called()
        self.health.assert_not_called()
        self.rollback.assert_called_once()

    def test_transient_recovers(self):
        self.setup_policy([TimeoutError(), None])
        self.assertIsNone(self.run_policy())
        self.assertEqual(self.operation.call_count, 2)
        self.wait.assert_called_once_with(1.0)
        self.rollback.assert_called_once()

    def test_four_attempts_and_all_delays(self):
        self.setup_policy([RuntimeError("secret")] * 4)
        self.assertEqual(self.run_policy(), Rejection("RETRY_EXHAUSTED", "RuntimeError", 4))
        self.assertEqual(self.operation.call_count, 4)
        self.assertEqual(self.rollback.call_count, 4)
        self.assertEqual([c.args[0] for c in self.wait.call_args_list], [1.0, 2.0, 4.0])
        self.health.assert_called_once()

    def test_unhealthy_after_exhaustion_never_dlq(self):
        self.setup_policy([RuntimeError()] * 4, healthy=False)
        with self.assertRaises(InfrastructureUnavailable):
            self.run_policy()

    def test_known_infra_no_event_retry(self):
        self.setup_policy([ConnectionError()])
        with self.assertRaises(InfrastructureUnavailable):
            self.run_policy()
        self.wait.assert_not_called()
        self.health.assert_not_called()

    def test_sqlstate_transient_and_availability(self):
        class PostgreSQLError(Exception):
            def __init__(self, pgcode):
                self.pgcode = pgcode

        self.setup_policy([PostgreSQLError("55P03"), None])  # lock unavailable
        self.assertIsNone(self.run_policy())
        self.wait.assert_called_once()
        self.setup_policy([PostgreSQLError("08006")])  # connection failure
        with self.assertRaises(InfrastructureUnavailable):
            self.run_policy()
        self.wait.assert_not_called()

    def test_rollback_or_health_error_is_infra(self):
        self.setup_policy([RuntimeError()])
        self.rollback.side_effect = ConnectionError()
        with self.assertRaises(InfrastructureUnavailable):
            self.run_policy()
        self.setup_policy([RuntimeError()] * 4)
        self.health.side_effect = ConnectionError()
        with self.assertRaises(InfrastructureUnavailable):
            self.run_policy()

    def test_shutdown_during_backoff_leaves_record_pending(self):
        self.setup_policy([RuntimeError()])
        self.wait.return_value = True
        with self.assertRaises(ProcessingStopped):
            self.run_policy()
        self.operation.assert_called_once()

    def test_infra_backoff_capped_before_jitter(self):
        settings = RetrySettings()
        self.assertEqual(infrastructure_delay(1, settings, random_value=lambda: 0), 1)
        self.assertEqual(infrastructure_delay(1000000, settings, random_value=lambda: 0), 60)
        self.assertEqual(infrastructure_delay(1000, settings, random_value=lambda: 1), 72)


class TestDlq(unittest.TestCase):
    def setUp(self):
        self.record = SourceRecord("orders-events", 2, 17, b"original", b"\xff\x00\x80")
        self.failure = Rejection("INVALID_JSON", "Invalid JSON", 1)

    def test_original_bytes_and_metadata(self):
        envelope = build_envelope(
            self.record, None, "delivery-processing-group", self.failure,
            now=datetime(2026, 12, 15, tzinfo=timezone.utc),
        )
        self.assertEqual(base64.b64decode(envelope["payload_original"]), self.record.value)
        self.assertEqual(base64.b64decode(envelope["source_key"]), self.record.key)
        self.assertEqual(envelope["source_offset"], 17)
        self.assertEqual(envelope["source_partition"], 2)
        self.assertEqual(envelope["source_topic"], "orders-events")
        self.assertEqual(envelope["consumer_group"], "delivery-processing-group")
        self.assertEqual(envelope["error_code"], "INVALID_JSON")
        self.assertEqual(envelope["attempts"], 1)
        self.assertIsNone(envelope["event_id"])
        self.assertEqual(envelope["failed_at"], "2026-12-15T00:00:00+00:00")

    def test_invalid_payload_and_tombstone(self):
        for payload in (b"\xff", b"{", b'{"speed":NaN}', None):
            with self.subTest(payload=payload), self.assertRaises(PermanentEventError):
                decode_record(SourceRecord("gps-events", 0, 0, None, payload))
        record = SourceRecord("gps-events", 0, 0, None, None)
        envelope = build_envelope(record, None, "ops", self.failure)
        self.assertIsNone(envelope["payload_original"])
        self.assertIsNone(envelope["source_key"])

    def test_valid_business_key_or_raw_source_key(self):
        self.assertEqual(dlq_key(self.record, {"order_id": 42}), b"42")
        for invalid in (True, "42", -1, None):
            self.assertEqual(dlq_key(self.record, {"order_id": invalid}), self.record.key)
        gps = SourceRecord("gps-events", 1, 5, b"x", b"{}")
        self.assertEqual(dlq_key(gps, {"driver_id": 4}), b"4")

    def test_four_topics(self):
        for topic in ("orders-events", "gps-events"):
            for role in ("ops", "analytics"):
                self.assertEqual(dlq_topic(topic, role), f"{topic}-dlq-{role}")

    def test_publication_waits_for_ack_and_preserves_bytes(self):
        producer = MagicMock()
        raw = b'{"event_id":"same-id","order_id":42}'
        record = SourceRecord("orders-events", 2, 18, b"42", raw)
        decoded = decode_record(record)
        envelope = publish_dlq(producer, record, decoded, consumer_group="ops",
                               role="ops", rejection=self.failure)
        call = producer.send.call_args
        self.assertEqual(call.args, ("orders-events-dlq-ops",))
        self.assertEqual(call.kwargs["key"], b"42")
        self.assertEqual(json.loads(call.kwargs["value"]), envelope)
        self.assertEqual(base64.b64decode(envelope["payload_original"]), raw)
        self.assertEqual(envelope["event_id"], "same-id")
        producer.send.return_value.get.assert_called_once_with(timeout=10)

    def test_dlq_ack_failure_is_infrastructure(self):
        producer = MagicMock()
        producer.send.return_value.get.side_effect = TimeoutError()
        with self.assertRaises(InfrastructureUnavailable):
            publish_dlq(producer, self.record, None, consumer_group="ops",
                        role="ops", rejection=self.failure)
