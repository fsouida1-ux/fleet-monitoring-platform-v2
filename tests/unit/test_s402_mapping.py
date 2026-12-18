"""Pure mapping tests, independent of Kafka, PostgreSQL and ClickHouse."""
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import json
import re
import unittest
from uuid import UUID

from analytics_mapping import GPS_COLUMNS, ORDER_COLUMNS, map_event
from ingest_version import IngestVersionClock
from delivery_shared.dlq import SourceRecord, decode_record
from delivery_shared.event_validation import validate_gps_event, validate_order_event
from delivery_shared.retry_policy import PermanentEventError
import validation as ops_validation

STAMP = "2026-01-01T10:00:00.123+01:00"
UTC_STAMP = datetime(2026, 1, 1, 9, 0, 0, 123000, tzinfo=timezone.utc)
RECEIVED = datetime(2026, 1, 1, 11, tzinfo=timezone.utc)
EVENT_ID = str(UUID("00000402-0000-4000-8000-000000000001"))


def gps(**changes):
    event = dict(event_id=EVENT_ID, event_type="GPS_UPDATE", schema_version=2,
                 driver_id=3, latitude=33.56, longitude=-7.61, speed_kmh=150,
                 gps_accuracy_m=3.5, event_time=STAMP, produced_at=STAMP)
    event.update(changes)
    return event


def order(**changes):
    event = dict(event_id=EVENT_ID, event_type="ORDER_CREATED", schema_version=2,
                 legacy_order=False, order_id=1, event_seq=1, customer_id=2,
                 merchant_id=3, zone_id=4, driver_id=None, amount=150.25,
                 currency="MAD", status="CREATED", created_at=STAMP,
                 promised_at="2026-01-01T12:00:00+01:00", assigned_at=None,
                 delivered_at=None, cancellation_reason=None, event_time=STAMP,
                 produced_at=STAMP)
    event.update(changes)
    return event


def record(topic, event):
    return SourceRecord(topic, 2, 41, b"7",
                        json.dumps(event, indent=2, ensure_ascii=False).encode("utf-8"))


def mapped(topic, event, version=10):
    r = record(topic, event)
    row = map_event(r, decode_record(r), received_at=RECEIVED, ingest_version=version)
    return row, dict(zip(row.columns, row.values))


class MappingTests(unittest.TestCase):
    def test_shared_validation_is_same_function(self):
        self.assertIs(ops_validation.validate_gps_event, validate_gps_event)
        self.assertIs(ops_validation.validate_order_event, validate_order_event)

    def test_exact_schema_columns(self):
        root = Path(__file__).resolve().parents[2]
        ddl = (root / "infrastructure/clickhouse/init/001_raw_schema.sql").read_text()
        for table, columns in (("gps_events", GPS_COLUMNS), ("order_events", ORDER_COLUMNS)):
            with self.subTest(table=table):
                body = re.search(r"CREATE TABLE IF NOT EXISTS raw\." + table +
                                 r"\s*\(\n(.*?)\n\) ENGINE", ddl, flags=re.S).group(1)
                actual = tuple(line.split()[0] for line in body.splitlines() if line.strip())
                self.assertEqual(actual, columns)

    def test_v2_gps_anomalies_are_not_scored(self):
        payload = gps(driver_id=999, speed_kmh=200)
        row, data = mapped("gps-events", payload)
        self.assertEqual(row.table, "raw.gps_events")
        self.assertEqual(data["driver_id"], 999)
        self.assertEqual(data["speed_kmh"], 200.0)
        self.assertEqual(data["event_time"], UTC_STAMP)
        self.assertEqual(data["produced_at"], UTC_STAMP)
        self.assertEqual(data["received_at"], RECEIVED)
        self.assertEqual(data["source_topic"], "gps-events")
        self.assertEqual(data["source_partition"], 2)
        self.assertEqual(data["source_offset"], 41)
        self.assertEqual(data["raw_payload"], record("gps-events", payload).value.decode("utf-8"))
        self.assertNotIn("dq_flag", data)
        self.assertNotIn("received_at", payload)

    def test_v2_order_amount_is_decimal_and_payload_exact(self):
        payload = order(amount=0.1)
        row, data = mapped("orders-events", payload)
        self.assertEqual(row.table, "raw.order_events")
        self.assertEqual(data["amount"], Decimal("0.10"))
        self.assertEqual(data["amount"].as_tuple().exponent, -2)
        self.assertEqual(data["promised_at"].hour, 11)
        self.assertFalse(data["legacy_order"])
        self.assertEqual(data["event_id"], EVENT_ID)
        self.assertEqual(data["raw_payload"], record("orders-events", payload).value.decode())

    def test_legacy_order_preserves_nulls_and_normalizes_old_status(self):
        payload = dict(event_id="old-id-1", order_id=7, status="ACCEPTED",
                       event_type="ORDER_ACCEPTED", driver_id=3, timestamp=STAMP)
        _, data = mapped("orders-events", payload)
        self.assertEqual(data["event_id"], "old-id-1")
        self.assertEqual(data["schema_version"], 1)
        self.assertTrue(data["legacy_order"])
        self.assertEqual(data["status"], "ASSIGNED")
        self.assertEqual(data["event_type"], "ORDER_ACCEPTED")
        self.assertEqual(data["event_time"], UTC_STAMP)
        for key in ("event_seq", "customer_id", "merchant_id", "zone_id",
                    "amount", "currency", "created_at", "promised_at",
                    "assigned_at", "delivered_at", "produced_at", "cancellation_reason"):
            with self.subTest(key=key):
                self.assertIsNone(data[key])
        self.assertEqual(json.loads(data["raw_payload"])["status"], "ACCEPTED")

    def test_legacy_order_with_real_sequence(self):
        _, data = mapped("orders-events", dict(event_id="old-2", order_id=7,
                                                  event_seq=9, status="DELIVERING", timestamp=STAMP))
        self.assertEqual(data["event_seq"], 9)
        self.assertEqual(data["status"], "IN_TRANSIT")

    def test_canonical_legacy_continuation(self):
        payload = order(schema_version=1, legacy_order=True, event_seq=2,
                        event_type="ORDER_STATUS_CHANGED", status="ASSIGNED",
                        driver_id=3, assigned_at=STAMP, merchant_id=None,
                        zone_id=None, amount=None, currency=None, promised_at=None)
        _, data = mapped("orders-events", payload)
        self.assertTrue(data["legacy_order"])
        self.assertEqual(data["event_seq"], 2)
        self.assertIsNone(data["amount"])
        self.assertIsNone(data["promised_at"])

    def test_legacy_gps(self):
        payload = dict(event_id="gps-v1", driver_id=9, latitude=1, longitude=2,
                       speed=12, timestamp=STAMP)
        _, data = mapped("gps-events", payload)
        self.assertEqual(data["schema_version"], 1)
        self.assertEqual(data["speed_kmh"], 12.0)
        self.assertEqual(data["event_time"], UTC_STAMP)
        self.assertIsNone(data["produced_at"])
        self.assertIsNone(data["gps_accuracy_m"])

    def test_replay_preserves_full_logical_grain(self):
        for topic, event, grain in (
            ("gps-events", gps(), ("driver_id", "event_time", "event_id")),
            ("orders-events", order(), ("order_id", "event_seq", "event_id")),
            ("orders-events", dict(event_id="legacy", order_id=7, timestamp=STAMP),
             ("order_id", "event_seq", "event_id")),
        ):
            with self.subTest(topic=topic):
                _, first = mapped(topic, event, 10)
                r = SourceRecord(topic, 2, 42, b"7", record(topic, event).value)
                row = map_event(r, decode_record(r), received_at=RECEIVED, ingest_version=11)
                second = dict(zip(row.columns, row.values))
                self.assertEqual(tuple(first[k] for k in grain), tuple(second[k] for k in grain))
                self.assertGreater(second["ingest_version"], first["ingest_version"])
                self.assertNotEqual(second["source_offset"], first["source_offset"])

    def test_invalid_or_unsupported(self):
        legacy = dict(event_id="old", order_id=7, timestamp=STAMP)
        for topic, payload, code in (
            ("gps-events", gps(schema_version=3), "UNSUPPORTED_SCHEMA"),
            ("gps-events", gps(schema_version=True), "UNSUPPORTED_SCHEMA"),
            ("gps-events", gps(speed_kmh=251), "INVALID_EVENT"),
            ("gps-events", gps(speed_kmh=-1), "INVALID_EVENT"),
            ("gps-events", gps(latitude=91), "INVALID_EVENT"),
            ("gps-events", gps(event_time="2025-01-01T00:00:00"), "INVALID_EVENT"),
            ("orders-events", order(schema_version=99), "UNSUPPORTED_SCHEMA"),
            ("orders-events", order(amount=0.123), "INVALID_EVENT"),
            ("orders-events", dict(legacy, order_id=None), "INVALID_EVENT"),
            ("orders-events", dict(legacy, timestamp=None), "INVALID_EVENT"),
            ("orders-events", dict(legacy, currency="USD"), "INVALID_EVENT"),
            ("orders-events", dict(legacy, amount="12"), "INVALID_EVENT"),
            ("orders-events", dict(legacy, status="NOT_A_STATUS"), "INVALID_EVENT"),
            ("orders-events", dict(legacy, merchant_id=True), "INVALID_EVENT"),
            ("orders-events", dict(legacy, timestamp="0000-01-01T00:00:00Z"), "INVALID_EVENT"),
            ("orders-events", dict(legacy, timestamp="10000-01-01T00:00:00Z"), "INVALID_EVENT"),
            ("orders-events", dict(legacy, received_at=STAMP), "INVALID_EVENT"),
            ("orders-events", [], "INVALID_EVENT"),
        ):
            with self.subTest(topic=topic, payload=payload):
                with self.assertRaises(PermanentEventError) as ctx:
                    mapped(topic, payload)
                self.assertEqual(ctx.exception.error_code, code)

    def test_missing_grain_rejected_only_in_analytics(self):
        event = dict(event_id="legacy-id")
        self.assertEqual(validate_order_event(event), (True, None))
        with self.assertRaises(PermanentEventError):
            mapped("orders-events", event)

    def test_invalid_json_keeps_exact_original(self):
        for value in (b"\xff", b"{oops", None, b'{"speed":NaN}'):
            r = SourceRecord("gps-events", 0, 1, b"1", value)
            with self.subTest(value=value), self.assertRaises(PermanentEventError) as ctx:
                decode_record(r)
            self.assertEqual(ctx.exception.error_code, "INVALID_JSON")
            self.assertEqual(r.value, value)

    def test_runtime_metadata_is_not_a_data_rejection(self):
        r = record("orders-events", order())
        with self.assertRaises(ValueError):
            map_event(r, decode_record(r), received_at=RECEIVED.replace(tzinfo=None),
                      ingest_version=1)

    def test_clock_strictly_monotonic_and_seeded(self):
        times = iter((100000, 100000, 99000, 200000))
        clock = IngestVersionClock(110, time_ns=lambda: next(times))
        self.assertEqual([clock.next() for _ in range(4)], [111, 112, 113, 200])
        with self.assertRaises(OverflowError):
            IngestVersionClock(2**64-1, time_ns=lambda: 1).next()


if __name__ == "__main__":
    unittest.main()
