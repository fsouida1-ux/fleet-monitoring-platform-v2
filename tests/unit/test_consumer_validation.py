"""Contrôle de l'intégration du validateur et du commit (sans réseau)."""
import importlib
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest


@pytest.fixture
def consumer_module(monkeypatch):
    monkeypatch.setenv("GPS_SPEED_THRESHOLD_KMH", "130")
    module = importlib.import_module("consumer")
    monkeypatch.setattr(module, "SPEED_THRESHOLD_KMH", 130)
    return module


@pytest.fixture
def db():
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.return_value = ("event-id",)
    return conn, cur


def gps(**overrides):
    event = dict(event_id="event-id", driver_id=1, latitude=33.5,
                 longitude=-7.5, speed=42, timestamp="2026-09-27T10:00:00Z")
    event.update(overrides)
    return event


@pytest.mark.parametrize("topic,event,expected_id", [
    ("gps-events", None, None),
    ("gps-events", [], None),
    ("gps-events", {"event_id": [1]}, None),
    ("gps-events", gps(event_id="x" * 51), None),
    ("gps-events", gps(driver_id=True), "event-id"),
    ("orders-events", {}, None),
    ("orders-events", {"event_id": "event-id", "order_id": True}, "event-id"),
])
def test_invalid_message_is_quarantined(consumer_module, db, topic, event, expected_id):
    conn, cur = db
    assert consumer_module.process_message(conn, topic, event) is True
    cur.execute.assert_called_once()
    sql, args = cur.execute.call_args.args
    assert "INSERT INTO invalid_events" in sql
    assert args[:2] == (expected_id, topic)
    assert json.loads(args[2]) == event
    assert args[3]
    conn.commit.assert_called_once_with()


@pytest.mark.parametrize("event", [
    gps(speed=float("nan")), gps(speed=float("inf")), gps(speed=-float("inf")),
    gps(event_id="bad\x00id"), gps(event_id="\ud800"),
])
def test_non_jsonb_payload_retained_as_text(consumer_module, db, event):
    conn, cur = db
    assert consumer_module.process_gps_event(conn, event)
    payload = cur.execute.call_args.args[1][2]
    # JSONB reçoit une chaîne valide, contenant la représentation originale.
    assert json.loads(payload) == json.dumps(event, ensure_ascii=True)
    conn.commit.assert_called_once_with()


@pytest.mark.parametrize("topic,event,expected_writes", [
    ("gps-events", gps(), ["processed_events", "driver_positions"]),
    ("orders-events", {"event_id": "event-id", "event_type": "ORDER_ACCEPTED",
                       "order_id": 1, "timestamp": "2026-09-27T10:00:00Z"}, ["processed_events"]),
])
def test_valid_message_keeps_existing_writes(consumer_module, db, topic, event, expected_writes):
    conn, cur = db
    if topic == "gps-events":
        cur.fetchone.side_effect = [("event-id",), None, (False,)]
        expected_writes = [*expected_writes, "driver_positions_current"]
    assert consumer_module.process_message(conn, topic, event)
    sql = [call.args[0] for call in cur.execute.call_args_list if "INSERT INTO" in call.args[0]]
    assert len(sql) == len(expected_writes)
    for statement, table in zip(sql, expected_writes):
        assert f"INSERT INTO {table}" in statement
    conn.commit.assert_called_once_with()


@pytest.mark.parametrize("topic,event", [("gps-events", gps()), ("orders-events", {"event_id": "event-id"})])
def test_duplicate_still_has_no_business_effect(consumer_module, db, topic, event):
    conn, cur = db
    cur.fetchone.return_value = None
    assert consumer_module.process_message(conn, topic, event)
    cur.execute.assert_called_once()
    conn.rollback.assert_called_once_with()
    conn.commit.assert_not_called()


@pytest.mark.parametrize("failure", [None, "execute", "commit"])
def test_offset_only_after_durable_quarantine(consumer_module, db, monkeypatch, failure):
    conn, cur = db
    kafka = MagicMock()
    kafka.__iter__.return_value = iter([SimpleNamespace(topic="gps-events", value=None)])
    shutdown = MagicMock()
    shutdown.is_requested.side_effect = [False, False, True]
    monkeypatch.setattr(consumer_module, "ShutdownController", lambda: shutdown)
    monkeypatch.setattr(consumer_module, "build_consumer", lambda: kafka)
    monkeypatch.setattr(consumer_module, "get_postgres_dsn", lambda: "test")
    monkeypatch.setattr(consumer_module.psycopg2, "connect", lambda _: conn)
    calls = []
    def durable_commit():
        if failure == "commit":
            raise RuntimeError("DB commit failed")
        calls.append("postgres")
    conn.commit.side_effect = durable_commit
    kafka.commit.side_effect = lambda: calls.append("kafka")
    if failure == "execute":
        cur.execute.side_effect = RuntimeError("DB insert failed")
    if failure:
        with pytest.raises(RuntimeError, match="DB"):
            consumer_module.main()
        kafka.commit.assert_not_called()
        assert calls == []
    else:
        consumer_module.main()
        assert calls == ["postgres", "kafka"]
    conn.close.assert_called_once_with()
    kafka.close.assert_called_once_with(autocommit=False)
