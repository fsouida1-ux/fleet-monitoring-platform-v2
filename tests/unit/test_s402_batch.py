"""Bounded batch, insert and retry policy tests, no external services."""
from datetime import datetime, timezone
import base64
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from analytics_batch import BatchBuffer, BatchProcessor, BatchSettings, ReceivedRecord, SourceBatch
from analytics_mapping import GPS_COLUMNS, MappedRow
from clickhouse_writer import ClickHouseWriter, is_clickhouse_infrastructure_error
from delivery_shared.dlq import SourceRecord
from delivery_shared.retry_policy import InfrastructureUnavailable, ProcessingStopped, RetrySettings
from ingest_version import IngestVersionClock

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def received(offset, *, invalid=False, topic="gps-events", partition=0):
    if invalid:
        value = b"\xff\x00"
    elif topic == "gps-events":
        value = json.dumps(dict(event_id=f"gps-{offset}", driver_id=1,
                                timestamp=NOW.isoformat(), latitude=33.5, longitude=-7.5,
                                speed=25)).encode()
    else:
        value = json.dumps(dict(event_id=f"order-{offset}", order_id=1,
                                timestamp=NOW.isoformat())).encode()
    return ReceivedRecord(SourceRecord(topic, partition, offset, b"1", value), NOW)


def batch(*offsets):
    return SourceBatch(tuple(received(offset) for offset in offsets))


class BatchBufferTests(unittest.TestCase):
    def test_defaults_and_env(self):
        self.assertEqual(BatchSettings.from_env({}), BatchSettings(100, 1))
        self.assertEqual(BatchSettings.from_env({"ANALYTICS_BATCH_MAX_RECORDS": "12",
                                                 "ANALYTICS_BATCH_MAX_AGE_SECONDS": "0.25"}),
                         BatchSettings(12, .25))
        for env in ({"ANALYTICS_BATCH_MAX_RECORDS": "0"}, {"ANALYTICS_BATCH_MAX_RECORDS": "1001"},
                    {"ANALYTICS_BATCH_MAX_AGE_SECONDS": "nan"},
                    {"ANALYTICS_BATCH_MAX_AGE_SECONDS": "0"}):
            with self.subTest(env=env), self.assertRaises(ValueError):
                BatchSettings.from_env(env)

    def test_max_size_and_flush(self):
        buf = BatchBuffer()
        for i in range(99):
            buf.append(received(i), now=0)
        self.assertFalse(buf.ready(.99))
        buf.append(received(99), now=.99)
        self.assertTrue(buf.ready(.99))
        self.assertEqual(buf.remaining, 0)
        with self.assertRaises(ValueError):
            buf.append(received(100), now=.99)
        self.assertEqual(buf.seal().next_offset, 100)
        self.assertEqual(buf.size, 0)

    def test_age_deadline_not_extended_by_later_arrivals(self):
        buf = BatchBuffer()
        buf.append(received(5), now=10)
        buf.append(received(6), now=10.9)
        self.assertFalse(buf.ready(10.99))
        self.assertTrue(buf.ready(11))
        self.assertEqual(buf.seal().next_offset, 7)
        self.assertFalse(buf.ready(12))

    def test_partition_and_order_protected(self):
        buf = BatchBuffer()
        buf.append(received(5), now=0)
        for item in (received(5), received(4), received(6, partition=1),
                     received(6, topic="orders-events")):
            with self.subTest(item=item), self.assertRaises(ValueError):
                buf.append(item, now=0)
        with self.assertRaises(ValueError):
            SourceBatch((received(0), received(1, partition=1)))
        with self.assertRaises(ValueError):
            SourceBatch(())
        # Kafka may expose holes in offsets; never fabricate a record or skip
        # one returned by poll. Runtime supplies the entire ordered prefix.
        self.assertEqual(batch(5, 8).next_offset, 9)


class ProcessorTests(unittest.TestCase):
    def setUp(self):
        self.writer = Mock()
        self.writer.healthy.return_value = True
        self.producer = Mock()
        self.waits = []
        self.duration = Mock()
        self.observer = Mock()
        self.processor = BatchProcessor(
            self.writer, self.producer, IngestVersionClock(time_ns=lambda: 100000),
            "delivery-analytics-group", settings=RetrySettings(jitter_ratio=0),
            observer=self.observer, observe_duration=self.duration,
            random_value=lambda: 0,
        )

    def wait(self, seconds):
        self.waits.append(seconds)
        return False

    def process(self, source_batch):
        return self.processor.process(source_batch, stopped=lambda: False, wait=self.wait)

    def test_100_records_one_insert_and_exact_commit_position(self):
        result = self.process(batch(*range(100)))
        self.assertEqual((result.written, result.rejected, result.next_offset), (100, 0, 100))
        self.writer.insert.assert_called_once()
        rows = self.writer.insert.call_args.args[0]
        self.assertEqual(len(rows), 100)
        versions = [row.values[-1] for row in rows]
        self.assertEqual(versions, sorted(set(versions)))
        self.duration.assert_called_once()
        self.producer.send.assert_not_called()

    def test_mixed_valid_and_invalid_confirmed(self):
        result = self.process(SourceBatch((received(1), received(2, invalid=True), received(3))))
        self.assertEqual((result.written, result.rejected, result.next_offset), (2, 1, 4))
        self.assertEqual(len(self.writer.insert.call_args.args[0]), 2)
        args, kwargs = self.producer.send.call_args
        self.assertEqual(args[0], "gps-events-dlq-analytics")
        envelope = json.loads(kwargs["value"])
        self.assertEqual(envelope["source_offset"], 2)
        self.assertEqual(envelope["attempts"], 1)
        self.assertEqual(base64.b64decode(envelope["payload_original"]), b"\xff\x00")
        self.assertEqual(envelope["consumer_group"], "delivery-analytics-group")
        self.producer.send.return_value.get.assert_called_once()
        self.assertEqual(self.waits, [])

    def test_orders_dlq_independent(self):
        r = SourceBatch((received(8, invalid=True, topic="orders-events"),))
        self.assertEqual(self.process(r).rejected, 1)
        self.assertEqual(self.producer.send.call_args.args[0], "orders-events-dlq-analytics")
        self.writer.insert.assert_not_called()

    def test_infrastructure_failure_no_outcome_or_dlq(self):
        self.writer.insert.side_effect = InfrastructureUnavailable("outage")
        with self.assertRaises(InfrastructureUnavailable):
            self.process(batch(1, 2))
        self.producer.send.assert_not_called()
        self.writer.insert.assert_called_once()
        self.assertEqual(self.waits, [])

    def test_dlq_failure_no_outcome_after_valid_insert(self):
        self.producer.send.return_value.get.side_effect = TimeoutError()
        with self.assertRaises(InfrastructureUnavailable):
            self.process(SourceBatch((received(1), received(2, invalid=True))))
        self.writer.insert.assert_called_once()

    def test_single_event_retries_then_dlq(self):
        self.writer.insert.side_effect = RuntimeError("poison")
        self.assertEqual(self.process(batch(1)).rejected, 1)
        self.assertEqual(self.writer.insert.call_count, 4)
        self.assertEqual(self.waits, [1, 2, 4])
        envelope = json.loads(self.producer.send.call_args.kwargs["value"])
        self.assertEqual((envelope["error_code"], envelope["attempts"]), ("RETRY_EXHAUSTED", 4))

    def test_batch_isolates_poison_with_four_total_attempts(self):
        attempts = {1: 0, 2: 0}

        def insert(rows):
            offsets = [dict(zip(row.columns, row.values))["source_offset"] for row in rows]
            for offset in offsets:
                attempts[offset] += 1
            if 2 in offsets:
                raise RuntimeError("bad row")

        self.writer.insert.side_effect = insert
        result = self.process(batch(1, 2))
        self.assertEqual((result.written, result.rejected, result.next_offset), (1, 1, 3))
        self.assertEqual(attempts, {1: 2, 2: 4})
        self.assertEqual(self.waits, [1, 1, 2, 4])
        envelope = json.loads(self.producer.send.call_args.kwargs["value"])
        self.assertEqual((envelope["source_offset"], envelope["attempts"]), (2, 4))

    def test_unknown_failure_unhealthy_target_never_dlq(self):
        self.writer.insert.side_effect = RuntimeError("ambiguous")
        self.writer.healthy.return_value = False
        with self.assertRaises(InfrastructureUnavailable):
            self.process(batch(1))
        self.assertEqual(self.writer.insert.call_count, 4)
        self.producer.send.assert_not_called()

    def test_stop_returns_no_outcome(self):
        with self.assertRaises(ProcessingStopped):
            self.processor.process(batch(1), stopped=lambda: True, wait=self.wait)
        self.writer.insert.assert_not_called()

    def test_duration_failure_does_not_break_durable_result(self):
        self.duration.side_effect = RuntimeError("monitor down")
        self.observer.side_effect = RuntimeError("monitor down")
        self.assertEqual(self.process(batch(9)).next_offset, 10)


class WriterTests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.writer = ClickHouseWriter(lambda: self.client)
        self.row = MappedRow("raw.gps_events", GPS_COLUMNS, tuple(range(len(GPS_COLUMNS))))

    def test_synchronous_explicit_column_insert(self):
        self.writer.insert([self.row, self.row])
        self.client.insert.assert_called_once_with(
            "raw.gps_events", [self.row.values, self.row.values],
            column_names=list(GPS_COLUMNS), settings={"async_insert": 0})

    def test_wrong_table_rejected_as_infrastructure(self):
        with self.assertRaises(InfrastructureUnavailable):
            self.writer.insert([MappedRow("marts.fact_gps", GPS_COLUMNS, self.row.values)])
        self.client.insert.assert_not_called()

    def test_connect_failure_is_infrastructure(self):
        writer = ClickHouseWriter(Mock(side_effect=RuntimeError("password")))
        with self.assertRaises(InfrastructureUnavailable):
            writer.insert([self.row])

    def test_permission_and_network_not_dlq(self):
        for exc in (RuntimeError("Code: 497. ACCESS_DENIED"),
                    RuntimeError("Code: 60. UNKNOWN_TABLE"),
                    RuntimeError("Code: 210. NETWORK_ERROR"),
                    TimeoutError(), ConnectionError()):
            with self.subTest(exc=exc):
                self.assertTrue(is_clickhouse_infrastructure_error(exc))
        self.assertFalse(is_clickhouse_infrastructure_error(RuntimeError("Code: 27. CANNOT_PARSE_INPUT_ASSERTION_FAILED")))
        self.client.insert.side_effect = RuntimeError("Code: 497. ACCESS_DENIED")
        with self.assertRaises(InfrastructureUnavailable):
            self.writer.insert([self.row])
        self.client.close.assert_called_once()

    def test_health_checks_destination_tables(self):
        self.client.query.return_value = SimpleNamespace(result_rows=[(1,)])
        self.assertTrue(self.writer.healthy())
        self.assertEqual(self.client.query.call_count, 3)
        self.client.query.side_effect = ConnectionError()
        self.assertFalse(self.writer.healthy())

    def test_clock_seeded_from_both_durable_tables(self):
        self.client.query.side_effect = [SimpleNamespace(result_rows=[(2**63,)]),
                                         SimpleNamespace(result_rows=[(None,)])]
        self.assertEqual(self.writer.new_version_clock().next(), 2**63 + 1)


if __name__ == "__main__":
    unittest.main()
