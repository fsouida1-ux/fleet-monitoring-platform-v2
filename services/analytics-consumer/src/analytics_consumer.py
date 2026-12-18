"""Independent Kafka consumer for ClickHouse raw events."""
from concurrent.futures import ThreadPoolExecutor
import logging
import os

import clickhouse_connect
from kafka import KafkaConsumer, KafkaProducer, TopicPartition, ConsumerRebalanceListener
from kafka.coordinator.assignors.range import RangePartitionAssignor
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata
import psycopg2

from analytics_batch import BatchProcessor, BatchSettings
from analytics_partition_loop import AnalyticsPartitionLoop
from clickhouse_writer import ClickHouseWriter
from delivery_shared.assignment_tracker import AssignmentTracker
from delivery_shared.config import (
    get_consumer_metrics_interval_seconds, get_consumer_retry_settings,
    get_kafka_bootstrap_servers, get_postgres_dsn,
)
from delivery_shared.consumer_metrics import ConsumerMetrics, notify_counter
from delivery_shared.dlq import dlq_topic
from delivery_shared.kafka_producer import idempotent_producer_options
from delivery_shared.retry_policy import (
    InfrastructureUnavailable, ProcessingStopped, infrastructure_delay,
    safe_failure_description,
)
from delivery_shared.shutdown import ShutdownController

LOG = logging.getLogger(__name__)
GROUP = "delivery-analytics-group"
TOPICS = ("orders-events", "gps-events")


class RebalanceListener(ConsumerRebalanceListener):
    def __init__(self, tracker):
        self.tracker = tracker

    def on_partitions_revoked(self, revoked):
        self.tracker.revoked(revoked)
        LOG.info("Analytics revoked: %s", revoked)

    def on_partitions_lost(self, lost):
        self.on_partitions_revoked(lost)

    def on_partitions_assigned(self, assigned):
        self.tracker.assigned(assigned)
        LOG.info("Analytics assigned: %s", assigned)


def close_consumer(consumer):
    if consumer is not None:
        try:
            consumer.close(autocommit=False, timeout_ms=5000)
        except Exception as exc:
            LOG.warning("Kafka consumer close failed: %s", safe_failure_description(exc))


def build_consumer(tracker, batch_settings):
    consumer = KafkaConsumer(
        bootstrap_servers=get_kafka_bootstrap_servers(), group_id=GROUP,
        enable_auto_commit=False, auto_offset_reset="earliest",
        max_poll_records=batch_settings.max_records, max_poll_interval_ms=300000,
        partition_assignment_strategy=[RangePartitionAssignor],
        allow_auto_create_topics=False,
    )
    try:
        consumer.subscribe(list(TOPICS), listener=RebalanceListener(tracker))
    except Exception:
        close_consumer(consumer)
        raise
    return consumer


def commit_batch(consumer, tp, next_offset):
    if tp not in consumer.assignment():
        raise InfrastructureUnavailable("Source partition no longer assigned")
    fields = OffsetAndMetadata._fields
    if fields == ("offset", "metadata", "leader_epoch"):
        value = OffsetAndMetadata(next_offset, "", -1)
    elif fields == ("offset", "metadata"):
        value = OffsetAndMetadata(next_offset, "")
    else:
        raise RuntimeError("Unsupported OffsetAndMetadata layout")
    consumer.commit({tp: value}, timeout_ms=5000)
    LOG.info("Analytics offset committed: %s next_offset=%s", tp, next_offset)


def clickhouse_client():
    # Fixed least-privilege account, credentials through Compose.
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123")),
        username="fleet_analytics",
        password=os.environ["CLICKHOUSE_ANALYTICS_PASSWORD"],
        connect_timeout=5, send_receive_timeout=15, query_retries=0,
    )


def broker_healthy(source_topic):
    """Fresh read-only probe, never joins/commits the analytics group."""
    reader = None
    try:
        reader = KafkaConsumer(
            bootstrap_servers=get_kafka_bootstrap_servers(),
            group_id=None, enable_auto_commit=False, request_timeout_ms=15000,
            session_timeout_ms=10000, heartbeat_interval_ms=3000,
            allow_auto_create_topics=False,
        )
        partitions = []
        for topic in (source_topic, dlq_topic(source_topic, "analytics")):
            ids = reader.partitions_for_topic(topic)
            if not ids:
                return False
            partitions.extend(TopicPartition(topic, partition) for partition in sorted(ids))
        ends = reader.end_offsets(partitions, timeout_ms=10000)
        return set(ends) == set(partitions) and all(
            type(offset) is int and offset >= 0 for offset in ends.values())
    except Exception as exc:
        LOG.warning("Analytics broker health failed: %s", safe_failure_description(exc))
        return False
    finally:
        close_consumer(reader)


class BatchWorker:
    """Only worker thread owns ClickHouse writer and DLQ producer."""
    def __init__(self, shutdown, settings, metrics):
        self.shutdown = shutdown
        self.settings = settings
        self.metrics = metrics
        self.writer = ClickHouseWriter(clickhouse_client)
        self.version_clock = None
        self.producer = None

    def close(self):
        self.writer.close()
        producer, self.producer = self.producer, None
        if producer is not None:
            try:
                producer.close(timeout=5)
            except Exception as exc:
                LOG.warning("Analytics DLQ producer close failed: %s", safe_failure_description(exc))

    def __call__(self, batch, cancelled):
        def stopped():
            return self.shutdown.is_requested() or cancelled.is_set()

        def wait(seconds):
            return stopped() or cancelled.wait(seconds) or stopped()

        if stopped():
            raise ProcessingStopped("Batch cancelled")
        try:
            if self.version_clock is None:
                self.version_clock = self.writer.new_version_clock()
            if self.producer is None:
                self.producer = KafkaProducer(
                    bootstrap_servers=get_kafka_bootstrap_servers(),
                    **idempotent_producer_options(),
                )
            processor = BatchProcessor(
                self.writer, self.producer, self.version_clock, GROUP,
                settings=self.settings,
                observer=self.metrics.observe if self.metrics else None,
                observe_duration=self.metrics.observe_duration if self.metrics else None,
                broker_healthy=broker_healthy,
            )
            return processor.process(batch, stopped=stopped, wait=wait)
        except (KafkaError, InfrastructureUnavailable, ConnectionError) as exc:
            self.close()
            if isinstance(exc, InfrastructureUnavailable):
                raise
            raise InfrastructureUnavailable("Analytics worker dependency unavailable") from exc
        except ProcessingStopped:
            self.close()
            raise


def run_consumer(shutdown, retry_settings, batch_settings, metrics):
    failures = 0
    observer = metrics.observe if metrics else None

    def on_progress():
        nonlocal failures
        failures = 0

    while not shutdown.is_requested():
        consumer = None
        retry = False
        tracker = AssignmentTracker()
        worker = BatchWorker(shutdown, retry_settings, metrics)
        try:
            consumer = build_consumer(tracker, batch_settings)
            LOG.info("Analytics consumer started: group=%s batch_records=%s batch_age=%s",
                     GROUP, batch_settings.max_records, batch_settings.max_age_seconds)
            with ThreadPoolExecutor(max_workers=1, thread_name_prefix="analytics") as executor:
                loop = AnalyticsPartitionLoop(
                    consumer, tracker, executor, worker, commit_batch,
                    batch_settings, retry_settings, shutdown, on_progress, observer=observer,
                )
                try:
                    loop.run()
                finally:
                    loop.cancel()
                    executor.submit(worker.close).result()
        except ProcessingStopped:
            break
        except (InfrastructureUnavailable, KafkaError, ConnectionError) as exc:
            failures += 1
            retry = True
            LOG.warning("Analytics session pending: %s", safe_failure_description(exc))
        finally:
            close_consumer(consumer)
        if retry:
            if shutdown.wait(infrastructure_delay(failures, retry_settings)):
                break
            notify_counter(observer, "session_retries", "session")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s %(message)s")
    if not os.getenv("CLICKHOUSE_ANALYTICS_PASSWORD"):
        raise ValueError("Missing CLICKHOUSE_ANALYTICS_PASSWORD")
    port = int(os.getenv("CLICKHOUSE_HTTP_PORT", "8123"))
    if not 1 <= port <= 65535:
        raise ValueError("Invalid CLICKHOUSE_HTTP_PORT")
    batch_settings = BatchSettings.from_env()
    retry_settings = get_consumer_retry_settings()
    shutdown = ShutdownController()
    shutdown.install()
    metrics = ConsumerMetrics(
        lambda: psycopg2.connect(get_postgres_dsn(), connect_timeout=3,
                                 options="-c lock_timeout=500 -c statement_timeout=2000"),
        GROUP, get_consumer_metrics_interval_seconds(),
    )
    try:
        metrics.start()
    except RuntimeError as exc:
        LOG.warning("Analytics metrics unavailable: %s", type(exc).__name__)
        run_consumer(shutdown, retry_settings, batch_settings, None)
        return
    try:
        run_consumer(shutdown, retry_settings, batch_settings, metrics)
    finally:
        metrics.close()


if __name__ == "__main__":
    main()
