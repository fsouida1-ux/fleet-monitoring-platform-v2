"""Bounded, ordered batches and durable outcomes; no Kafka commit here."""
from dataclasses import dataclass, replace
from datetime import datetime
import logging
import math
import os
import random
import time

from analytics_mapping import map_event
from delivery_shared.consumer_metrics import notify_counter
from delivery_shared.dlq import SourceRecord, decode_record, publish_dlq
from delivery_shared.retry_policy import (
    InfrastructureUnavailable, PermanentEventError, ProcessingStopped, Rejection,
    RetrySettings, is_infrastructure_error, jittered, process_with_retry,
    safe_failure_description,
)

LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class BatchSettings:
    max_records: int = 100
    max_age_seconds: float = 1.0

    def __post_init__(self):
        if type(self.max_records) is not int or not 1 <= self.max_records <= 1000:
            raise ValueError("Batch size must be between 1 and 1000")
        if (type(self.max_age_seconds) not in (int, float)
                or not math.isfinite(self.max_age_seconds)
                or not 0 < self.max_age_seconds <= 60):
            raise ValueError("Batch age must be in (0, 60] seconds")

    @classmethod
    def from_env(cls, environ=None):
        env = os.environ if environ is None else environ
        try:
            return cls(int(env.get("ANALYTICS_BATCH_MAX_RECORDS", "100")),
                       float(env.get("ANALYTICS_BATCH_MAX_AGE_SECONDS", "1")))
        except (TypeError, ValueError) as exc:
            raise ValueError("Invalid analytics batch configuration") from exc


@dataclass(frozen=True)
class ReceivedRecord:
    source: SourceRecord
    received_at: datetime


@dataclass(frozen=True)
class SourceBatch:
    records: tuple[ReceivedRecord, ...]

    def __post_init__(self):
        if not self.records:
            raise ValueError("Empty batch")
        first = self.records[0].source
        last_offset = -1
        for record in self.records:
            source = record.source
            if (source.topic, source.partition) != (first.topic, first.partition):
                raise ValueError("A batch cannot mix partitions or topics")
            if source.offset <= last_offset:
                raise ValueError("Offsets must be strictly increasing")
            last_offset = source.offset

    @property
    def topic(self):
        return self.records[0].source.topic

    @property
    def partition(self):
        return self.records[0].source.partition

    @property
    def next_offset(self):
        """Kafka commits the next offset, only when the entire batch completed."""
        return self.records[-1].source.offset + 1


class BatchBuffer:
    """One poll-thread buffer per owned partition, with a fixed deadline."""
    def __init__(self, settings=BatchSettings()):
        self.settings = settings
        self._records = []
        self._first_at = None

    @property
    def size(self):
        return len(self._records)

    @property
    def remaining(self):
        return self.settings.max_records - self.size

    def append(self, record, *, now):
        if self.remaining == 0:
            raise ValueError("Batch buffer full")
        if self._records:
            previous = self._records[-1].source
            source = record.source
            if ((source.topic, source.partition) != (previous.topic, previous.partition)
                    or source.offset <= previous.offset):
                raise ValueError("Out-of-order or mixed partition buffer")
        else:
            self._first_at = now
        self._records.append(record)

    def ready(self, now):
        return bool(self._records and
                    (self.remaining == 0 or now - self._first_at >= self.settings.max_age_seconds))

    def seal(self):
        batch = SourceBatch(tuple(self._records))
        self._records.clear()
        self._first_at = None
        return batch


@dataclass(frozen=True)
class BatchResult:
    written: int
    rejected: int
    next_offset: int


class BatchProcessor:
    """Return only after all records were inserted or confirmed in the DLQ.

    Whole-batch failure leaves every source offset pending, including any
    earlier successful inserts/ACKs. Physical replay is tolerated. The
    caller must commit only while it still owns this partition.
    """
    def __init__(self, writer, producer, version_clock, group, *,
                 settings=RetrySettings(), observer=None, observe_duration=None,
                 broker_healthy=None, random_value=random.random, clock=time.monotonic):
        if len(settings.event_delays) != 3:
            raise ValueError("Expected exactly three event retry delays")
        self.writer = writer
        self.producer = producer
        self.version_clock = version_clock
        self.group = group
        self.settings = settings
        self.observer = observer
        self.observe_duration = observe_duration
        self.broker_healthy = broker_healthy
        self.random_value = random_value
        self.clock = clock

    def _counter(self, name, topic):
        notify_counter(self.observer, name, topic)

    def _write(self, rows, topic, stopped):
        if stopped():
            raise ProcessingStopped("Batch stopped")
        start = self.clock()
        self.writer.insert(rows)
        if self.observe_duration is not None:
            try:
                self.observe_duration(topic, (self.clock() - start) * 1000, len(rows))
            except Exception as exc:
                LOG.warning("Insert duration observation dropped: %s", type(exc).__name__)
        for _ in rows:
            self._counter("messages_written", topic)

    def _send_rejection(self, source, decoded, rejection, stopped):
        if stopped():
            raise ProcessingStopped("Batch stopped before DLQ ACK")
        publish_dlq(self.producer, source, decoded, consumer_group=self.group,
                    role="analytics", rejection=rejection)
        self._counter("messages_rejected", source.topic)
        LOG.warning("Analytics DLQ confirmed %s/%s/%s code=%s",
                    source.topic, source.partition, source.offset, rejection.error_code)

    def _retry_one(self, item, topic, stopped, wait, *, prior_attempt=False):
        source, decoded, row = item
        settings = self.settings
        if prior_attempt:
            # A batch attempt counts for each row. After an ambiguous
            # non-infrastructure failure, isolate records with the remaining
            # three attempts (delays 1, 2, 4 with the default settings).
            self._counter("event_retries", topic)
            if wait(jittered(settings.event_delays[0], settings, self.random_value)):
                raise ProcessingStopped("Stopped before isolated retry")
            settings = replace(settings, event_delays=settings.event_delays[1:])

        def operation():
            self._write([row], topic, stopped)

        def retry_wait(seconds):
            self._counter("event_retries", topic)
            return wait(seconds)

        rejection = process_with_retry(
            operation, rollback=lambda: None,  # no cross-system transaction/rollback
            dependencies_healthy=lambda: (self.writer.healthy() and
                (self.broker_healthy is None or self.broker_healthy(topic))), wait=retry_wait,
            settings=settings, random_value=self.random_value,
        )
        if rejection is None:
            return True
        if prior_attempt:
            rejection = replace(rejection, attempts=rejection.attempts + 1)
        self._send_rejection(source, decoded, rejection, stopped)
        return False

    def process(self, batch: SourceBatch, *, stopped, wait):
        valid, invalid = [], []
        for record in batch.records:
            if stopped():
                raise ProcessingStopped("Batch stopped during mapping")
            decoded = None
            try:
                decoded = decode_record(record.source)
                row = map_event(record.source, decoded, received_at=record.received_at,
                                ingest_version=self.version_clock.next())
                valid.append((record.source, decoded, row))
            except PermanentEventError as exc:
                invalid.append((record.source, decoded,
                                Rejection(exc.error_code, exc.error_message, 1)))

        written, rejected = 0, 0
        if len(valid) == 1:
            written = int(self._retry_one(valid[0], batch.topic, stopped, wait))
            rejected = 1 - written
        elif valid:
            try:
                self._write([item[2] for item in valid], batch.topic, stopped)
                written = len(valid)
            except ProcessingStopped:
                raise
            except Exception as exc:
                if is_infrastructure_error(exc):
                    raise InfrastructureUnavailable(safe_failure_description(exc)) from exc
                LOG.warning("Batch insert failed; isolate records: %s",
                            safe_failure_description(exc))
                for item in valid:
                    if self._retry_one(item, batch.topic, stopped, wait, prior_attempt=True):
                        written += 1
                    else:
                        rejected += 1

        for source, decoded, rejection in invalid:
            self._send_rejection(source, decoded, rejection, stopped)
            rejected += 1

        if stopped():
            raise ProcessingStopped("Stopped before durable batch outcome")
        if written + rejected != len(batch.records):
            raise RuntimeError("Incomplete batch accounting")
        return BatchResult(written, rejected, batch.next_offset)
