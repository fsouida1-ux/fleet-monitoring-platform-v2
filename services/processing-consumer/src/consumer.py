"""
Processing Consumer — robustesse (Jour 4) + orders-events (Jour 5/6, reprise)

Rôle : consommer gps-events ET orders-events, valider, dédupliquer de façon
PERSISTANTE (table processed_events + contrainte UNIQUE), nettoyer les types,
écrire dans PostgreSQL de façon transactionnelle (section 6.3), puis committer
manuellement l'offset Kafka.

orders-events : historique des transitions et détection des trous de séquence. orders (table
transactionnelle) reste la SEULE source de vérité sur le statut d'une
commande — le trigger PostgreSQL l'a déjà mise à jour avant même que le
message Kafka ne soit publié. Le consumer ne réécrit jamais orders ; il conserve les transitions.
"""

import json
import logging
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor

from kafka import KafkaConsumer, KafkaProducer, TopicPartition, ConsumerRebalanceListener
from kafka.errors import KafkaError
from kafka.coordinator.assignors.range import RangePartitionAssignor
from kafka.structs import OffsetAndMetadata
import psycopg2

from delivery_shared.config import (
    get_postgres_dsn,
    get_kafka_bootstrap_servers,
    get_consumer_retry_settings,
    get_consumer_db_timeouts,
    get_consumer_metrics_interval_seconds,
)
from validation import validate_gps_event, validate_order_event, valid_event_id
from cleaning import clean_gps_event
from gps_quality import is_impossible_jump

from delivery_shared.alerts import apply_gps_alerts
from delivery_shared.pipeline_metrics import emit_metric
from delivery_shared.consumer_metrics import ConsumerMetrics, notify_counter
from delivery_shared.shutdown import ShutdownController
from delivery_shared.kafka_producer import idempotent_producer_options
from delivery_shared.dlq import dlq_topic
from delivery_shared.retry_policy import (
    InfrastructureUnavailable, PermanentEventError, ProcessingStopped,
    infrastructure_delay, safe_failure_description,
)
from dlq_runtime import handle_record
from partition_loop import AssignmentTracker, PartitionLoop

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

GPS_TOPIC = "gps-events"
ORDERS_TOPIC = "orders-events"
CONSUMER_GROUP = "delivery-processing-group"

SPEED_THRESHOLD_KMH = 130.0


class RebalanceListener(ConsumerRebalanceListener):
    """Callbacks run on the Kafka IO thread. Never block or commit here."""
    def __init__(self, tracker):
        self.tracker = tracker

    def on_partitions_revoked(self, revoked):
        self.tracker.revoked(revoked)
        logger.info("S303 revoked: %s", revoked)

    def on_partitions_lost(self, lost):
        self.on_partitions_revoked(lost)

    def on_partitions_assigned(self, assigned):
        self.tracker.assigned(assigned)
        logger.info("S303 assigned: %s", assigned)


def build_consumer(tracker) -> KafkaConsumer:
    consumer = KafkaConsumer(
        bootstrap_servers=get_kafka_bootstrap_servers(),
        group_id=CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
        max_poll_interval_ms=300000,
        partition_assignment_strategy=[RangePartitionAssignor],
    )
    try:
        consumer.subscribe(
            [GPS_TOPIC, ORDERS_TOPIC], listener=RebalanceListener(tracker),
        )
    except Exception:
        consumer.close(autocommit=False, timeout_ms=5000)
        raise
    return consumer


def _quarantine_payload(event: object) -> str:
    """Sérialise un rejet pour JSONB, sans perdre les valeurs non représentables.

    Pour NaN/Inf, NUL ou Unicode invalide, conserver le JSON resérialisé
    comme une chaîne JSONB plutôt que modifier les valeurs du message.
    """
    try:
        payload = json.dumps(event, allow_nan=False, ensure_ascii=False)
        payload.encode("utf-8")
        if "\\u0000" not in payload:
            return payload
    except (ValueError, UnicodeEncodeError):
        pass
    return json.dumps(json.dumps(event, ensure_ascii=True))


def _reject_event(conn, topic: str, event: object, reason: str) -> bool:
    # Existing domain validation, now surfaced to the raw-record DLQ layer.
    # GPS_JUMP still uses the separate atomic PostgreSQL quarantine.
    version = event.get("schema_version") if isinstance(event, dict) else None
    supported = (2,) if topic == GPS_TOPIC else (1, 2)
    version_present = isinstance(event, dict) and "schema_version" in event
    code = ("UNSUPPORTED_SCHEMA" if version_present and
            (type(version) is not int or version not in supported)
            else "INVALID_EVENT")
    raise PermanentEventError(code, reason)


def build_dlq_producer():
    return KafkaProducer(
        bootstrap_servers=get_kafka_bootstrap_servers(),
        **idempotent_producer_options(),
    )


def process_gps_event(conn, event: object, *, observer=None) -> bool:
    """Validate and persist GPS effects atomically; offsets follow commit."""
    received = datetime.now(timezone.utc)
    is_valid, reason = validate_gps_event(event)
    if not is_valid:
        return _reject_event(conn, GPS_TOPIC, event, reason)

    event_id = event["event_id"]
    cleaned = clean_gps_event(event)
    driver = cleaned["driver_id"]
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO processed_events (consumer_group, event_id, event_type) VALUES (%s, %s, %s)
                ON CONFLICT (consumer_group, event_id) DO NOTHING RETURNING event_id
                """, (CONSUMER_GROUP, event_id, event.get("event_type", "GPS_UPDATE")))
            if cur.fetchone() is None:
                conn.rollback()
                notify_counter(observer, "messages_duplicate", GPS_TOPIC)
                return True

            # Serialize same-driver comparisons even when no current row exists.
            cur.execute("SELECT pg_advisory_xact_lock(203,%s)", (driver,))
            cur.execute("""SELECT latitude,longitude,event_time,gps_accuracy_m
                FROM driver_positions_current WHERE driver_id=%s""", (driver,))
            previous = cur.fetchone()
            quarantined = is_impossible_jump(cleaned, previous)
            if quarantined:
                cur.execute("""INSERT INTO invalid_events(event_id,topic,raw_payload,reason)
                    VALUES (%s,%s,%s,%s)""", (event_id, GPS_TOPIC, _quarantine_payload(event), "GPS_JUMP"))
                logger.warning("GPS_JUMP driver_id=%s event_id=%s", driver, event_id)
            else:
                cur.execute("SELECT NOT EXISTS (SELECT 1 FROM drivers WHERE driver_id=%s)", (driver,))
                unknown = cur.fetchone()[0]
                values = (driver, cleaned["latitude"], cleaned["longitude"], cleaned["speed"],
                          cleaned["recorded_at"], event_id, cleaned["schema_version"],
                          cleaned["gps_accuracy_m"], cleaned["produced_at"], received, unknown)
                cur.execute("""INSERT INTO driver_positions(driver_id,latitude,longitude,speed,
                    recorded_at,event_id,schema_version,gps_accuracy_m,produced_at,received_at,unknown_driver)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""", values)
                cur.execute("""INSERT INTO driver_positions_current(driver_id,latitude,longitude,speed,
                    event_time,event_id,schema_version,gps_accuracy_m,produced_at,received_at,unknown_driver)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (driver_id) DO UPDATE SET latitude=EXCLUDED.latitude,
                    longitude=EXCLUDED.longitude,speed=EXCLUDED.speed,event_time=EXCLUDED.event_time,
                    event_id=EXCLUDED.event_id,schema_version=EXCLUDED.schema_version,
                    gps_accuracy_m=EXCLUDED.gps_accuracy_m,produced_at=EXCLUDED.produced_at,
                    received_at=EXCLUDED.received_at,unknown_driver=EXCLUDED.unknown_driver
                    WHERE EXCLUDED.event_time > driver_positions_current.event_time""", values)
                if unknown:
                    logger.info("UNKNOWN_DRIVER driver_id=%s event_id=%s", driver, event_id)
                if previous is None or cleaned["recorded_at"] > previous[2]:
                    apply_gps_alerts(cur, driver, event_id, cleaned["speed"],
                                     datetime.now(timezone.utc), SPEED_THRESHOLD_KMH)
        conn.commit()
        notify_counter(observer, "messages_rejected" if quarantined else "messages_written", GPS_TOPIC)
        return True
    except Exception:
        conn.rollback()
        raise


def process_order_event(conn, event: object, *, observer=None) -> bool:
    """Historique et déduplication atomiques ; orders reste la source de vérité."""
    is_valid, reason = validate_order_event(event)
    if not is_valid:
        return _reject_event(conn, ORDERS_TOPIC, event, reason)

    event_id = event["event_id"]

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO processed_events (consumer_group, event_id, event_type)
            VALUES (%s, %s, %s)
            ON CONFLICT (consumer_group, event_id) DO NOTHING
            RETURNING event_id
            """,
            (CONSUMER_GROUP, event_id, event.get("event_type", "ORDER_UNKNOWN")),
        )
        inserted = cur.fetchone()

        if inserted is None:
            logger.warning("Doublon détecté (processed_events), ignoré: %s", event_id)
            conn.rollback()
            notify_counter(observer, "messages_duplicate", ORDERS_TOPIC)
            return True

        # Historical unversioned messages already have their authoritative history
        # backfilled from the Outbox by 014; never invent missing sequence/IDs.
        if "schema_version" in event:
            cur.execute("SELECT legacy_order FROM orders WHERE order_id=%s", (event["order_id"],))
            row = cur.fetchone()
            if row is None or row[0] is not (event["schema_version"] == 1):
                conn.rollback()
                return _reject_event(conn, ORDERS_TOPIC, event, "Commande inconnue ou version incompatible")
            cur.execute("""
                INSERT INTO order_status_history (order_id,event_seq,event_id,event_type,
                    schema_version,status,driver_id,event_time,produced_at,received_at,legacy_order)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp(),%s)
                ON CONFLICT (order_id,event_seq) DO NOTHING RETURNING event_id
                """, (event["order_id"],event["event_seq"],event_id,event["event_type"],
                      event["schema_version"],event["status"],event["driver_id"],
                      event["event_time"],event["produced_at"],event["schema_version"] == 1))
            if cur.fetchone() is None:
                # A distinct identity claiming the same business transition is invalid.
                cur.execute("SELECT event_id FROM order_status_history WHERE order_id=%s AND event_seq=%s",
                            (event["order_id"],event["event_seq"]))
                if cur.fetchone() != (event_id,):
                    conn.rollback()
                    return _reject_event(conn, ORDERS_TOPIC, event, "Conflit order_id/event_seq")
            cur.execute("""
                SELECT max(event_seq),count(*) FROM order_status_history WHERE order_id=%s
                """, (event["order_id"],))
            maximum, count = cur.fetchone()
            if maximum != count:
                emit_metric(cur, "seq_gap", maximum - count,
                            {"consumer_group": CONSUMER_GROUP, "order_id": event["order_id"],
                             "event_id": event_id, "max_seq": maximum, "observed_count": count}, "WARNING")
                logger.warning("seq_gap order_id=%s max=%s count=%s", event["order_id"], maximum, count)

    conn.commit()
    notify_counter(observer, "messages_written", ORDERS_TOPIC)
    logger.info(
        "Événement order traité: order_id=%s type=%s status=%s",
        event.get("order_id"), event.get("event_type"), event.get("status"),
    )
    return True


def process_message(conn, topic: str, event: object, *, observer=None) -> bool:
    """Dispatch selon le topic Kafka — métadonnée fiable, pas déduite du contenu."""
    if topic == GPS_TOPIC:
        return process_gps_event(conn, event, observer=observer)
    elif topic == ORDERS_TOPIC:
        return process_order_event(conn, event, observer=observer)
    else:
        raise RuntimeError("Unexpected source topic")


def dependencies_healthy(conn, source_topic):
    """Check PostgreSQL and actual Kafka partition end offsets.

    A fresh non-group client prevents cached metadata or an ambiguous
    AdminClient response shape from making the health decision.
    This read-only probe never joins a group or commits an offset.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        postgres_ok = cur.fetchone() == (1,)
    conn.rollback()
    if not postgres_ok:
        logger.warning("PostgreSQL health check did not return 1")
        return False

    required = (source_topic, dlq_topic(source_topic, "ops"))
    reader = KafkaConsumer(
        bootstrap_servers=get_kafka_bootstrap_servers(),
        group_id=None, enable_auto_commit=False, request_timeout_ms=15000,
        session_timeout_ms=10000, heartbeat_interval_ms=3000,
    )
    try:
        partitions = []
        for topic in required:
            ids = reader.partitions_for_topic(topic)
            if not ids:
                logger.warning("Kafka health: no partitions for %s", topic)
                return False
            partitions.extend(TopicPartition(topic, p) for p in sorted(ids))
        ends = reader.end_offsets(partitions, timeout_ms=10000)
        healthy = set(ends) == set(partitions) and all(
            type(offset) is int and offset >= 0 for offset in ends.values()
        )
        if not healthy:
            logger.warning("Kafka health: incomplete or invalid partition end offsets")
        return healthy
    finally:
        reader.close(autocommit=False, timeout_ms=5000)


def commit_record(consumer, message):
    """Advance only this fully handled source record, with a bounded call."""
    tp = TopicPartition(message.topic, message.partition)
    if tp not in consumer.assignment():
        raise InfrastructureUnavailable("Source partition no longer assigned")
    # Kafka-python versions use 2 or 3 offset metadata fields.
    fields = OffsetAndMetadata._fields
    if fields == ("offset", "metadata", "leader_epoch"):
        metadata = OffsetAndMetadata(message.offset + 1, "", -1)
    elif fields == ("offset", "metadata"):
        metadata = OffsetAndMetadata(message.offset + 1, "")
    else:
        raise RuntimeError("Unsupported OffsetAndMetadata layout")
    consumer.commit({tp: metadata}, timeout_ms=5000)


class RecordWorker:
    """Own PostgreSQL and DLQ producer exclusively in the single worker thread."""
    def __init__(self, shutdown, settings, observer=None):
        self.shutdown = shutdown
        self.settings = settings
        self.observer = observer
        self.lock_timeout, self.statement_timeout = get_consumer_db_timeouts()
        self.conn = None
        self.producer = None

    def close(self):
        close_resources(None, self.conn, self.producer)
        self.conn = self.producer = None

    def __call__(self, message, cancelled):
        def wait(seconds):
            # The loop sets cancelled on revoke or session shutdown.
            return self.shutdown.is_requested() or cancelled.wait(seconds) or self.shutdown.is_requested()

        if self.shutdown.is_requested() or cancelled.is_set():
            raise ProcessingStopped("Record cancelled before processing")
        try:
            if self.conn is None:
                self.conn = psycopg2.connect(
                    get_postgres_dsn(), connect_timeout=5,
                    options=f"-c lock_timeout={self.lock_timeout} -c statement_timeout={self.statement_timeout}",
                )
            if self.producer is None:
                self.producer = build_dlq_producer()
            if self.shutdown.is_requested() or cancelled.is_set():
                raise ProcessingStopped("Record cancelled before processing")
            handle_record(
                self.conn, self.producer, message, group=CONSUMER_GROUP,
                process=lambda conn, topic, event: process_message(conn, topic, event, observer=self.observer),
                identify=valid_event_id, observer=self.observer,
                dependencies_healthy=lambda topic: dependencies_healthy(self.conn, topic),
                wait=wait, settings=self.settings,
            )
        except (InfrastructureUnavailable, KafkaError, psycopg2.Error, ConnectionError) as exc:
            self.close()  # reconnect on the next eligible record, not the poll loop
            if isinstance(exc, InfrastructureUnavailable):
                raise
            raise InfrastructureUnavailable("Worker dependency unavailable") from exc
        except ProcessingStopped:
            self.close()
            raise


def close_resources(consumer, conn, producer):
    # Cleanup errors must never turn a failed source record into success.
    for resource, close in (
        (consumer, lambda: consumer.close(autocommit=False, timeout_ms=5000)),
        (producer, lambda: producer.close(timeout=5)),
        (conn, lambda: conn.close()),
    ):
        if resource is not None:
            try:
                close()
            except Exception as exc:
                logger.warning("Resource close failed: %s", safe_failure_description(exc))


def run_consumer(shutdown, settings, observer):
    failures = 0

    def on_progress():
        nonlocal failures
        failures = 0

    while not shutdown.is_requested():
        consumer = None
        retry = False
        tracker = AssignmentTracker()
        worker = RecordWorker(shutdown, settings, observer)
        try:
            consumer = build_consumer(tracker)
            logger.info("Operational consumer started")
            with ThreadPoolExecutor(max_workers=1, thread_name_prefix="business") as executor:
                loop = PartitionLoop(
                    consumer, tracker, executor, worker, commit_record,
                    settings, shutdown, on_progress, observer=observer,
                )
                try:
                    loop.run()
                finally:
                    # Worker close runs on its owning thread after any active task.
                    loop.cancel()
                    executor.submit(worker.close).result()
        except ProcessingStopped:
            break
        except (InfrastructureUnavailable, KafkaError, psycopg2.Error, ConnectionError) as exc:
            # Broker/poll/commit errors: ownership uncertain, close without commit.
            # PostgreSQL/DLQ errors in the worker instead back off by partition.
            failures += 1
            retry = True
            logger.error("Consumer session pending: %s; cause=%s",
                         safe_failure_description(exc),
                         safe_failure_description(exc.__cause__) if exc.__cause__ else "none")
        finally:
            close_resources(consumer, None, None)

        if retry:
            if shutdown.wait(infrastructure_delay(failures, settings)):
                break
            notify_counter(observer, "session_retries", "session")


def main():
    shutdown = ShutdownController()
    shutdown.install()
    settings = get_consumer_retry_settings()
    # Separate connection; never share the business connection or Kafka client.
    metrics = ConsumerMetrics(
        lambda: psycopg2.connect(get_postgres_dsn(), connect_timeout=3,
                                 options="-c lock_timeout=500 -c statement_timeout=2000"),
        CONSUMER_GROUP, get_consumer_metrics_interval_seconds(),
    )
    try:
        metrics.start()
    except RuntimeError as exc:
        logger.error("Metrics thread unavailable error_type=%s", type(exc).__name__)
        run_consumer(shutdown, settings, None)
        return
    try:
        run_consumer(shutdown, settings, metrics.observe)
    finally:
        metrics.close()


if __name__ == "__main__":
    main()
