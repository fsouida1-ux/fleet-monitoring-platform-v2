"""Kafka I/O only. Stamp once and retry exactly the same payload/identity."""
import json
import logging
import time
from datetime import datetime, timezone

logger = logging.getLogger(__name__)


def build_kafka_producer():
    from kafka import KafkaProducer
    from delivery_shared.config import get_kafka_bootstrap_servers

    options = dict(bootstrap_servers=get_kafka_bootstrap_servers(), acks="all",
                   retries=0, max_block_ms=5000, request_timeout_ms=10000,
                   value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
                   key_serializer=lambda k: str(k).encode("utf-8"))
    # Do not change the client in S2; use native idempotence when supported.
    if "enable_idempotence" in KafkaProducer.DEFAULT_CONFIG:
        options.update(enable_idempotence=True, retries=3)
    return KafkaProducer(**options)


def publish_event(producer, event: dict, *, attempts: int = 3, sleep=time.sleep):
    if attempts < 1:
        raise ValueError("attempts must be positive")
    # No mutation of the pure generator result.
    payload = dict(event)
    payload.setdefault("produced_at", datetime.now(timezone.utc).isoformat())
    for attempt in range(attempts):
        try:
            producer.send("gps-events", key=payload["driver_id"], value=payload).get(timeout=10)
            return payload
        except Exception:
            if attempt + 1 == attempts:
                logger.exception("GPS publication failed definitively: event_id=%s", payload["event_id"])
                raise
            logger.warning("GPS retry %s: event_id=%s", attempt + 1, payload["event_id"])
            sleep(2 ** attempt)
