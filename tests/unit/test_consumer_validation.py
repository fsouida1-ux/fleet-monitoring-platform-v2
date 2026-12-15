"""Contrôle de l'intégration du validateur et du commit (sans réseau)."""
import importlib
import json
from types import SimpleNamespace
from delivery_shared.retry_policy import PermanentEventError, InfrastructureUnavailable, RetrySettings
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
def test_invalid_message_is_permanent(consumer_module, db, topic, event, expected_id):
    conn, cur = db
    with pytest.raises(PermanentEventError, match=".+") as exc:
        consumer_module.process_message(conn, topic, event)
    assert exc.value.error_code == "INVALID_EVENT"
    assert consumer_module.valid_event_id(event) == expected_id
    cur.execute.assert_not_called()
    conn.commit.assert_not_called()


@pytest.mark.parametrize("event", [
    gps(speed=float("nan")), gps(speed=float("inf")), gps(speed=-float("inf")),
    gps(event_id="bad\x00id"), gps(event_id="\ud800"),
])
def test_non_jsonb_payload_retained_as_text(consumer_module, db, event):
    conn, cur = db
    with pytest.raises(PermanentEventError):
        consumer_module.process_gps_event(conn, event)
    payload = consumer_module._quarantine_payload(event)
    # JSONB reçoit une chaîne valide, contenant la représentation originale.
    assert json.loads(payload) == json.dumps(event, ensure_ascii=True)
    conn.commit.assert_not_called()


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


@pytest.mark.parametrize("failure", [False, True])
def test_offset_only_after_handled_record(consumer_module, db, monkeypatch, failure):
    conn, _ = db
    kafka = MagicMock()
    message = SimpleNamespace(topic="gps-events", partition=2, offset=17, value=b"bad")
    kafka.__iter__.return_value = iter([message])
    shutdown = MagicMock()
    shutdown.is_requested.side_effect = [False, False, True]
    calls = []

    def handle(*args, **kwargs):
        if failure:
            raise InfrastructureUnavailable("DLQ or storage unavailable")
        calls.append("durable")

    monkeypatch.setattr(consumer_module, "handle_record", handle)
    kafka.assignment.return_value = {consumer_module.TopicPartition("gps-events", 2)}
    kafka.commit.side_effect = lambda offsets: calls.append(offsets)

    if failure:
        with pytest.raises(InfrastructureUnavailable):
            consumer_module.process_session(kafka, conn, MagicMock(), shutdown,
                                            RetrySettings(), lambda: None)
        kafka.commit.assert_not_called()
    else:
        consumer_module.process_session(kafka, conn, MagicMock(), shutdown,
                                        RetrySettings(), lambda: None)
        assert calls[0] == "durable"
        kafka.commit.assert_called_once()
        offsets = calls[1]
        assert list(offsets) == [consumer_module.TopicPartition("gps-events", 2)]
        assert list(offsets.values())[0].offset == 18


def test_no_commit_for_revoked_partition(consumer_module):
    kafka = MagicMock()
    kafka.assignment.return_value = set()
    message = SimpleNamespace(topic="gps-events", partition=2, offset=7)
    with pytest.raises(InfrastructureUnavailable):
        consumer_module.commit_record(kafka, message)
    kafka.commit.assert_not_called()


@pytest.mark.parametrize("scenario", [
    "healthy", "missing_topic", "incomplete_offsets", "invalid_offset",
    "postgres_unhealthy", "broker_error",
])
def test_dependency_health_probes_real_partition_offsets(consumer_module, db, monkeypatch, scenario):
    conn, cur = db
    cur.fetchone.return_value = (0,) if scenario == "postgres_unhealthy" else (1,)
    reader = MagicMock()
    factory = MagicMock(return_value=reader)
    monkeypatch.setattr(consumer_module, "KafkaConsumer", factory)
    monkeypatch.setattr(consumer_module, "get_kafka_bootstrap_servers", lambda: ["broker:9092"])
    source = "gps-events"
    dlq = "gps-events-dlq-ops"
    tp = consumer_module.TopicPartition
    partitions = [tp(source, 0), tp(source, 1), tp(dlq, 0)]
    reader.partitions_for_topic.side_effect = [{0, 1}, set() if scenario == "missing_topic" else {0}]
    ends = dict.fromkeys(partitions, 0)
    if scenario == "incomplete_offsets":
        del ends[partitions[-1]]
    if scenario == "invalid_offset":
        ends[partitions[-1]] = -1
    reader.end_offsets.return_value = ends
    if scenario == "broker_error":
        reader.end_offsets.side_effect = RuntimeError("broker unavailable")
        with pytest.raises(RuntimeError, match="broker unavailable"):
            consumer_module.dependencies_healthy(conn, source)
    else:
        assert consumer_module.dependencies_healthy(conn, source) is (scenario == "healthy")
    cur.execute.assert_called_once_with("SELECT 1")
    conn.rollback.assert_called_once_with()
    conn.commit.assert_not_called()
    if scenario == "postgres_unhealthy":
        factory.assert_not_called()
    else:
        factory.assert_called_once_with(bootstrap_servers=["broker:9092"],
                                        group_id=None, enable_auto_commit=False)
        reader.close.assert_called_once_with(autocommit=False)
        if scenario == "missing_topic":
            reader.end_offsets.assert_not_called()
        else:
            reader.end_offsets.assert_called_once_with(partitions)
    reader.commit.assert_not_called()
