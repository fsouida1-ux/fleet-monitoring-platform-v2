"""S1.03 : tests ciblés du polling Outbox (sans serveur externe)."""
import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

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
