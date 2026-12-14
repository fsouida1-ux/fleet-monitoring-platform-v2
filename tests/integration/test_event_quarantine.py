"""Vérification JSONB réelle, sur une table temporaire de même structure V1."""
import importlib
import json

import pytest


@pytest.fixture
def quarantine_db(monkeypatch):
    monkeypatch.setenv("GPS_SPEED_THRESHOLD_KMH", "130")
    consumer = importlib.import_module("consumer")
    conn = consumer.psycopg2.connect(consumer.get_postgres_dsn())
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TEMP TABLE invalid_events (
                    id SERIAL PRIMARY KEY,
                    event_id VARCHAR(50), topic VARCHAR(50) NOT NULL,
                    raw_payload JSONB NOT NULL, reason TEXT NOT NULL,
                    received_at TIMESTAMPTZ DEFAULT now()
                )
            """)
        conn.commit()
        yield consumer, conn
    finally:
        conn.close()


@pytest.mark.parametrize("topic,event,expected_id,text_fallback", [
    ("gps-events", None, None, False),
    ("gps-events", {"event_id": [1]}, None, False),
    ("gps-events", {"event_id": "bad-id", "speed": float("nan")}, "bad-id", True),
    ("gps-events", {"event_id": "bad\x00id"}, None, True),
    ("orders-events", {"event_id": "x" * 51}, None, False),
])
def test_quarantine_jsonb_insert(quarantine_db, topic, event, expected_id, text_fallback):
    consumer, conn = quarantine_db
    assert consumer.process_message(conn, topic, event)
    with conn.cursor() as cur:
        cur.execute("SELECT event_id, topic, raw_payload, reason FROM pg_temp.invalid_events")
        rows = cur.fetchall()
    expected = json.dumps(event, ensure_ascii=True) if text_fallback else event
    assert len(rows) == 1
    assert rows[0][:3] == (expected_id, topic, expected)
    assert rows[0][3]
