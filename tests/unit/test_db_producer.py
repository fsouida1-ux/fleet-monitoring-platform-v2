"""S1.03 : tests ciblés du polling Outbox (sans serveur externe)."""
import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

from delivery_shared.kafka_producer import idempotent_producer_options
from delivery_shared.shutdown import ShutdownController

path = Path(__file__).resolve().parents[2] / "services/db-producer/src/producer.py"
spec = importlib.util.spec_from_file_location("db_producer_s103", path)
producer_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer_module)


def setup_poll():
    conn = MagicMock()
    cursor = conn.cursor.return_value.__enter__.return_value
    row = {
        "id": "550e8400-e29b-41d4-a716-446655440000",
        "aggregateid": "42",
        "type": "ORDER_CREATED",
        "payload": {
            "event_id": "legacy-event-42",
            "event_type": "ORDER_CREATED",
            "order_id": 42,
            "timestamp": "2026-12-14T10:00:00+00:00",
        },
    }
    cursor.fetchall.return_value = [row]
    return conn, cursor, MagicMock(), row


def test_publication_preserves_payload_and_marks_after_ack():
    conn, cursor, producer, row = setup_poll()
    def confirm(**kwargs):
        cursor.execute.assert_called_once_with(producer_module.SELECT_UNPUBLISHED_SQL)
        conn.commit.assert_not_called()
    producer.send.return_value.get.side_effect = confirm
    assert producer_module.poll_and_publish(conn, producer, ShutdownController()) == 1
    producer.send.assert_called_once_with("orders-events", key="42", value=row["payload"])
    cursor.execute.assert_called_with(producer_module.MARK_PUBLISHED_SQL, (row["id"],))
    conn.commit.assert_called_once()


def test_failed_ack_leaves_pending_then_retries_same_identity():
    conn, cursor, producer, row = setup_poll()
    producer.send.return_value.get.side_effect = [TimeoutError("no ack"), None]
    assert producer_module.poll_and_publish(conn, producer, ShutdownController()) == 0
    cursor.execute.assert_called_once_with(producer_module.SELECT_UNPUBLISHED_SQL)
    conn.commit.assert_not_called()
    assert producer_module.poll_and_publish(conn, producer, ShutdownController()) == 1
    assert producer.send.call_count == 2
    assert producer.send.call_args_list[0] == producer.send.call_args_list[1]
    assert producer.send.call_args.kwargs["value"]["event_id"] == "legacy-event-42"
    conn.commit.assert_called_once()


def test_builder_enables_qualified_idempotence_and_preserves_serializers(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "test-broker:9092")
    factory = MagicMock()
    monkeypatch.setattr(producer_module, "KafkaProducer", factory)
    assert producer_module.build_kafka_producer() is factory.return_value
    kwargs = factory.call_args.kwargs
    assert kwargs["bootstrap_servers"] == "test-broker:9092"
    assert {k: kwargs[k] for k in idempotent_producer_options()} == idempotent_producer_options()
    assert kwargs["key_serializer"](42) == b"42"
    assert kwargs["value_serializer"]({"event_id": "same"}) == b'{"event_id": "same"}'
