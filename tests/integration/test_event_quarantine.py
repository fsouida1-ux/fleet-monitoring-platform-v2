"""Real DB traces for DLQ: lossless payload, durable ACK marker and replay."""
import base64
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import psycopg2
import pytest

from consumer import process_message, valid_event_id
from delivery_shared.config import get_postgres_dsn
from delivery_shared.retry_policy import InfrastructureUnavailable, RetrySettings
from dlq_runtime import handle_record

GROUP = "s302-integration-isolated"


@pytest.fixture
def quarantine_db():
    conn = psycopg2.connect(get_postgres_dsn())
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM invalid_events WHERE consumer_group=%s", (GROUP,))
        conn.commit()
        yield conn
    finally:
        conn.rollback()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM invalid_events WHERE consumer_group=%s", (GROUP,))
        conn.commit()
        conn.close()


def handle(conn, producer, message):
    handle_record(
        conn, producer, message, group=GROUP, process=process_message,
        identify=valid_event_id, dependencies_healthy=lambda _: True,
        wait=lambda _: False, settings=RetrySettings(),
    )


@pytest.mark.parametrize("topic,key,payload,reason,expected_id", [
    ("gps-events", b"\xff\x00", b"\xff", "INVALID_JSON", None),
    ("gps-events", None, None, "INVALID_JSON", None),
    ("gps-events", b"x", b'{"event_id":"bad-id","speed":251}', "INVALID_EVENT", "bad-id"),
    ("gps-events", b"x", b'{"event_id":"bad\\u0000id"}', "INVALID_EVENT", None),
    ("orders-events", b"1", b'{"event_id":"unknown","schema_version":999}', "UNSUPPORTED_SCHEMA", "unknown"),
])
def test_dlq_trace_and_original_bytes(quarantine_db, topic, key, payload, reason, expected_id):
    conn = quarantine_db
    producer = MagicMock()
    message = SimpleNamespace(topic=topic, key=key, value=payload, partition=1, offset=42)
    handle(conn, producer, message)
    handle(conn, producer, message)  # same offset already confirmed
    producer.send.assert_called_once()
    producer.send.return_value.get.assert_called_once()
    with conn.cursor() as cur:
        cur.execute("""SELECT event_id,topic,raw_payload,reason,source_partition,source_offset,
            dlq_confirmed_at FROM invalid_events WHERE consumer_group=%s""", (GROUP,))
        row, = cur.fetchall()
    assert row[0:2] == (expected_id, topic)
    envelope = row[2]
    assert row[3:6] == (reason, 1, 42)
    assert row[6] is not None
    assert envelope["attempts"] == 1
    assert envelope["payload_original"] == (
        None if payload is None else base64.b64encode(payload).decode("ascii"))
    assert envelope["source_key"] == (
        None if key is None else base64.b64encode(key).decode("ascii"))
    assert json.loads(producer.send.call_args.kwargs["value"]) == envelope


def test_pending_dlq_trace_survives_publish_failure(quarantine_db):
    conn = quarantine_db
    producer = MagicMock()
    producer.send.return_value.get.side_effect = [TimeoutError(), None]
    message = SimpleNamespace(topic="gps-events", key=b"k", value=b"{", partition=1, offset=99)
    with pytest.raises(InfrastructureUnavailable):
        handle(conn, producer, message)
    with conn.cursor() as cur:
        cur.execute("""SELECT raw_payload,dlq_confirmed_at FROM invalid_events
                        WHERE consumer_group=%s""", (GROUP,))
        envelope, confirmed = cur.fetchone()
    assert confirmed is None
    conn.rollback()
    handle(conn, producer, message)
    with conn.cursor() as cur:
        cur.execute("""SELECT raw_payload,dlq_confirmed_at FROM invalid_events
                        WHERE consumer_group=%s""", (GROUP,))
        row, = cur.fetchall()
    assert row[0] == envelope
    assert row[1] is not None
    assert producer.send.call_args_list[0] == producer.send.call_args_list[1]
