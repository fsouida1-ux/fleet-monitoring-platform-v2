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

from kafka import KafkaConsumer
import psycopg2

from delivery_shared.config import (
    get_postgres_dsn,
    get_kafka_bootstrap_servers,
)
from validation import validate_gps_event, validate_order_event, valid_event_id
from cleaning import clean_gps_event
from gps_quality import is_impossible_jump

from delivery_shared.shutdown import ShutdownController

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

GPS_TOPIC = "gps-events"
ORDERS_TOPIC = "orders-events"
CONSUMER_GROUP = "delivery-processing-group"

SPEED_THRESHOLD_KMH = 130.0


def build_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        GPS_TOPIC,
        ORDERS_TOPIC,
        bootstrap_servers=get_kafka_bootstrap_servers(),
        group_id=CONSUMER_GROUP,
        enable_auto_commit=False,
        consumer_timeout_ms=1000,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )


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
    event_id = valid_event_id(event)
    logger.warning("Événement invalide [%s, id=%r]: %s", topic, event_id, reason)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO invalid_events (event_id, topic, raw_payload, reason)
            VALUES (%s, %s, %s, %s)
            """,
            (event_id, topic, _quarantine_payload(event), reason),
        )
    # Une exception SQL remonte au consumer ; aucun succès ni commit Kafka.
    conn.commit()
    return True


def process_gps_event(conn, event: object) -> bool:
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
                INSERT INTO processed_events (event_id, event_type) VALUES (%s, %s)
                ON CONFLICT (event_id) DO NOTHING RETURNING event_id
                """, (event_id, event.get("event_type", "GPS_UPDATE")))
            if cur.fetchone() is None:
                conn.rollback()
                return True

            # Serialize same-driver comparisons even when no current row exists.
            cur.execute("SELECT pg_advisory_xact_lock(203,%s)", (driver,))
            cur.execute("""SELECT latitude,longitude,event_time,gps_accuracy_m
                FROM driver_positions_current WHERE driver_id=%s""", (driver,))
            previous = cur.fetchone()
            if is_impossible_jump(cleaned, previous):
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
                if cleaned["speed"] > SPEED_THRESHOLD_KMH:
                    cur.execute("""INSERT INTO alerts(alert_type,driver_id,details) VALUES (%s,%s,%s)""",
                        ("ANOMALOUS_SPEED", driver, json.dumps({"speed": cleaned["speed"],
                          "threshold": SPEED_THRESHOLD_KMH, "event_id": event_id})))
        conn.commit()
        return True
    except Exception:
        conn.rollback()
        raise


def process_order_event(conn, event: object) -> bool:
    """Historique et déduplication atomiques ; orders reste la source de vérité."""
    is_valid, reason = validate_order_event(event)
    if not is_valid:
        return _reject_event(conn, ORDERS_TOPIC, event, reason)

    event_id = event["event_id"]

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO processed_events (event_id, event_type)
            VALUES (%s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (event_id, event.get("event_type", "ORDER_UNKNOWN")),
        )
        inserted = cur.fetchone()

        if inserted is None:
            logger.warning("Doublon détecté (processed_events), ignoré: %s", event_id)
            conn.rollback()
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
                logger.warning("seq_gap order_id=%s max=%s count=%s", event["order_id"], maximum, count)

    conn.commit()
    logger.info(
        "Événement order traité: order_id=%s type=%s status=%s",
        event.get("order_id"), event.get("event_type"), event.get("status"),
    )
    return True


def process_message(conn, topic: str, event: object) -> bool:
    """Dispatch selon le topic Kafka — métadonnée fiable, pas déduite du contenu."""
    if topic == GPS_TOPIC:
        return process_gps_event(conn, event)
    elif topic == ORDERS_TOPIC:
        return process_order_event(conn, event)
    else:
        logger.warning("Topic inconnu, événement ignoré: %s (%s)", topic, event)
        return True


def main():
    shutdown = ShutdownController()
    shutdown.install()
    consumer = build_consumer()

    try:
        conn = psycopg2.connect(get_postgres_dsn())
        try:
            logger.info("Processing Consumer démarré, écoute sur '%s' et '%s'...", GPS_TOPIC, ORDERS_TOPIC)

            while not shutdown.is_requested():
                for message in consumer:
                    if shutdown.is_requested():
                        break

                    event = message.value
                    # DEBUG plutôt que INFO : utile en investigation ponctuelle,
                    # mais trop verbeux pour tourner en continu sur un flux GPS
                    # haute fréquence (section 4 du cahier des charges).
                    logger.debug("Message reçu [%s]: %s", message.topic, event)

                    success = process_message(conn, message.topic, event)

                    if success:
                        consumer.commit()
                        logger.info("Offset committé (%s, event_id=%s)", message.topic, valid_event_id(event))
        finally:
            conn.close()
    finally:
        logger.info("Arrêt du Processing Consumer...")
        consumer.close(autocommit=False)
        logger.info("Processing Consumer arrêté.")


if __name__ == "__main__":
    main()
