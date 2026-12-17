"""Operational integration of durable rejection traces and Kafka DLQ ACKs.

PostgreSQL stores pending/confirmed DLQ traces keyed by source Kafka coordinates.
Kafka and PostgreSQL do not share an atomic transaction; a crash after DLQ ACK
but before marking it confirmed can cause a physical duplicate in the DLQ.
The source is not committable until the confirmed trace is durable.
"""
import json
import logging

from delivery_shared.consumer_metrics import notify_counter
from delivery_shared.dlq import (
    SourceRecord, build_envelope, decode_record, dlq_topic, publish_envelope,
)
from delivery_shared.retry_policy import (
    InfrastructureUnavailable, PermanentEventError, process_with_retry,
)

logger = logging.getLogger(__name__)


def source_identity(record, group):
    return (group, record.topic, record.partition, record.offset)


def _find_trace(cur, record, group):
    cur.execute("""
        SELECT raw_payload, dlq_confirmed_at
        FROM invalid_events
        WHERE consumer_group=%s AND topic=%s AND source_partition=%s
          AND source_offset=%s
        """, source_identity(record, group))
    return cur.fetchone()


def load_trace(conn, record, group):
    try:
        with conn.cursor() as cur:
            row = _find_trace(cur, record, group)
        conn.rollback()  # end read-only transaction before business processing
        return row
    except Exception as exc:
        raise InfrastructureUnavailable("DLQ trace lookup failed") from exc


def persist_pending(conn, record, decoded, group, rejection, event_id):
    envelope = build_envelope(record, decoded, group, rejection)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO invalid_events
                    (consumer_group,topic,source_partition,source_offset,event_id,raw_payload,reason)
                VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (consumer_group,topic,source_partition,source_offset) DO NOTHING
                """, (*source_identity(record, group), event_id,
                      json.dumps(envelope, ensure_ascii=True), rejection.error_code))
            row = _find_trace(cur, record, group)
            if row is None:
                raise RuntimeError("Missing rejection trace")
        conn.commit()
        return row
    except Exception as exc:
        raise InfrastructureUnavailable("Pending DLQ trace not durable") from exc


def mark_confirmed(conn, record, group):
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE invalid_events
                SET dlq_confirmed_at=COALESCE(dlq_confirmed_at,clock_timestamp())
                WHERE consumer_group=%s AND topic=%s AND source_partition=%s
                  AND source_offset=%s
                """, source_identity(record, group))
            if cur.rowcount != 1:
                raise RuntimeError("Missing pending rejection trace")
        conn.commit()
    except Exception as exc:
        raise InfrastructureUnavailable("DLQ confirmation trace not durable") from exc


def handle_record(conn, producer, message, *, group, process, identify,
                  dependencies_healthy, wait, settings, observer=None):
    """Return only after successful business processing or confirmed DLQ trace."""
    record = SourceRecord.from_message(message)
    trace = load_trace(conn, record, group)
    decoded = None
    attempts = 0

    def operation():
        nonlocal decoded, attempts
        attempts += 1
        if attempts > 1:
            notify_counter(observer, "event_retries", record.topic)
        decoded = decode_record(record)
        if process(conn, record.topic, decoded) is not True:
            raise RuntimeError("Processing did not report durable success")

    if trace is None:
        rejection = process_with_retry(
            operation, rollback=conn.rollback,
            dependencies_healthy=lambda: dependencies_healthy(record.topic),
            wait=wait, settings=settings,
        )
        if rejection is None:
            return
        trace = persist_pending(conn, record, decoded, group, rejection, identify(decoded))
    else:
        # Terminal decision already persisted. Never reapply effects or change
        # the failure envelope on replay of the same Kafka source offset.
        try:
            decoded = decode_record(record)
        except PermanentEventError:
            decoded = None

    envelope, confirmed = trace
    if confirmed is not None:
        notify_counter(observer, "messages_duplicate", record.topic)
        logger.info("DLQ already confirmed: %s/%s/%s", record.topic, record.partition, record.offset)
        return

    topic = dlq_topic(record.topic, "ops")
    publish_envelope(producer, record, decoded, topic, envelope)
    mark_confirmed(conn, record, group)
    notify_counter(observer, "messages_rejected", record.topic)
    logger.warning("DLQ confirmed: %s/%s/%s code=%s",
                   record.topic, record.partition, record.offset, envelope["error_code"])
