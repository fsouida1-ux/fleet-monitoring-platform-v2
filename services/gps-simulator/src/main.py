"""One service: orchestrate the pure generator and Kafka publisher."""
import logging
import os
import time
from datetime import datetime, timezone

from delivery_shared.shutdown import ShutdownController
from generator import GPSGenerator
from publisher import build_kafka_producer, publish_event

logging.basicConfig(level=logging.INFO, format="%(asctime)s [gps-simulator] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def wait_for_observation(event, shutdown, now=lambda: datetime.now(timezone.utc)):
    at = datetime.fromisoformat(event["event_time"])
    while not shutdown.is_requested():
        remaining = (at - now()).total_seconds()
        if remaining <= 0:
            return True
        if shutdown.wait(remaining):
            return False
    return False


def main():
    shutdown = ShutdownController()
    shutdown.install()
    interval = float(os.getenv("GPS_INTERVAL_SECONDS", "1"))
    duration = float(os.getenv("GPS_DURATION_SECONDS", "0"))
    if not 0 <= duration < float("inf"):
        raise ValueError("GPS_DURATION_SECONDS must be finite and nonnegative")
    producer = build_kafka_producer()
    try:
        configured_start = os.getenv("GPS_START_TIME", "").strip()
        start = datetime.fromisoformat(configured_start) if configured_start else datetime.now(timezone.utc)
        if start.tzinfo is None or start.utcoffset() is None or start > datetime.now(timezone.utc):
            raise ValueError("GPS_START_TIME must have a timezone and not be in the future")
        generator = GPSGenerator(os.getenv("GPS_SIMULATOR_SEED", "42"), start, interval,
                                 float(os.getenv("GPS_FAULT_PROBABILITY", "0.08")))
        began = time.monotonic()
        while not shutdown.is_requested() and (duration == 0 or generator.tick * interval < duration):
            # Pace to scheduled event_time, even when Kafka takes longer than a tick.
            if shutdown.wait(max(0, began + generator.tick * interval - time.monotonic())):
                break
            published = {}
            for event in generator.next_batch():
                if not wait_for_observation(event, shutdown):
                    break
                event_id = event["event_id"]
                # Intentional duplicates retain original produced_at too.
                published[event_id] = publish_event(producer, published.get(event_id, event))
            logger.info("GPS tick=%s confirmed_ids=%s", generator.tick, len(published))
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
