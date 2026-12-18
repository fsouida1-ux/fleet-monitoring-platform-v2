"""Poll-thread ownership, bounded partition-local buffers and explicit commits."""
from dataclasses import dataclass, field
from datetime import datetime, timezone
import logging
from threading import Event
import time

from analytics_batch import BatchBuffer, BatchResult, ReceivedRecord, SourceBatch
from delivery_shared.consumer_metrics import notify_counter
from delivery_shared.dlq import SourceRecord
from delivery_shared.retry_policy import (
    InfrastructureUnavailable, ProcessingStopped, infrastructure_delay, safe_failure_description,
)

LOG = logging.getLogger(__name__)


@dataclass
class Pending:
    token: int
    buffer: BatchBuffer
    batch: SourceBatch | None = None
    failures: int = 0
    retry_at: float = 0.0
    cancelled: Event = field(default_factory=Event)


class AnalyticsPartitionLoop:
    """At most one bounded buffer/lot per assigned partition; one worker.

    All group consumer operations remain on the poll thread. Old-generation
    results are discarded, even if ClickHouse accepted their inserts.
    """
    def __init__(self, consumer, tracker, executor, work, commit, batch_settings,
                 retry_settings, shutdown, on_progress, *, clock=time.monotonic,
                 utc_now=lambda: datetime.now(timezone.utc), delay=infrastructure_delay,
                 poll_ms=50, observer=None):
        self.consumer = consumer
        self.tracker = tracker
        self.executor = executor
        self.work = work
        self.commit = commit
        self.batch_settings = batch_settings
        self.retry_settings = retry_settings
        self.shutdown = shutdown
        self.on_progress = on_progress
        self.clock = clock
        self.utc_now = utc_now
        self.delay = delay
        self.poll_ms = poll_ms
        self.observer = observer
        self.pending = {}
        self.active = None

    def _owned(self, tp, token):
        return (self.tracker.owns(tp, token) and tp in self.consumer.assignment()
                and self.tracker.owns(tp, token))

    def _discard_revoked(self):
        for tp, item in list(self.pending.items()):
            if not self._owned(tp, item.token):
                item.cancelled.set()
                del self.pending[tp]
                LOG.info("Analytics revoked partition; buffered work discarded: %s", tp)

    def _rewind_ambiguous(self, tp, token):
        if not self._owned(tp, token):
            return
        committed = self.consumer.committed(tp, timeout_ms=5000)
        if not self._owned(tp, token):
            return
        try:
            if committed is None:
                self.consumer.seek_to_beginning(tp)
            else:
                self.consumer.seek(tp, committed)
        except (AssertionError, ValueError) as exc:
            raise InfrastructureUnavailable("Assignment changed while rewinding") from exc

    def _seal_ready(self):
        now = self.clock()
        for tp, item in list(self.pending.items()):
            if (item.batch is not None or not self._owned(tp, item.token)
                    or not item.buffer.ready(now)):
                continue
            item.batch = item.buffer.seal()
            try:
                self.consumer.pause(tp)
            except (AssertionError, ValueError) as exc:
                raise InfrastructureUnavailable("Assignment changed while pausing") from exc
            LOG.info("Analytics partition paused: %s batch_size=%s first_offset=%s",
                     tp, len(item.batch.records), item.batch.records[0].source.offset)

    def _poll(self):
        before = self.tracker.snapshot()
        # Conservatively cap a poll by the smallest remaining open buffer.
        # Even if all returned records belong to that partition, it cannot overflow.
        capacities = [item.buffer.remaining for tp, item in self.pending.items()
                      if item.batch is None and self._owned(tp, item.token)]
        limit = min([self.batch_settings.max_records, *capacities])
        if limit < 1:
            raise InfrastructureUnavailable("Unsealed full buffer")
        records = self.consumer.poll(timeout_ms=self.poll_ms, max_records=limit)
        after = self.tracker.snapshot()
        self._discard_revoked()
        now, received_at = self.clock(), self.utc_now()
        if sum(len(messages) for messages in records.values()) > limit:
            raise InfrastructureUnavailable("Kafka returned more records than requested")
        for tp, messages in records.items():
            if not messages:
                continue
            token = after.get(tp)
            if token is None or not self._owned(tp, token):
                continue
            if before.get(tp) != token:
                self._rewind_ambiguous(tp, token)
                continue
            item = self.pending.get(tp)
            if item is None:
                item = Pending(token, BatchBuffer(self.batch_settings))
                self.pending[tp] = item
            if item.token != token or item.batch is not None or len(messages) > item.buffer.remaining:
                raise InfrastructureUnavailable("Partition buffer invariant violated")
            for message in messages:
                source = SourceRecord.from_message(message)
                if (source.topic, source.partition) != (tp.topic, tp.partition):
                    raise InfrastructureUnavailable("Kafka returned a mismatched partition")
                try:
                    item.buffer.append(ReceivedRecord(source, received_at), now=now)
                except ValueError as exc:
                    raise InfrastructureUnavailable("Kafka returned nonordered records") from exc
                notify_counter(self.observer, "messages_read", source.topic)

    def _complete(self):
        if self.active is None:
            return
        tp, item, future = self.active
        if not future.done():
            return
        self.active = None
        if self.pending.get(tp) is not item or not self._owned(tp, item.token):
            try:
                future.result()
            except Exception as exc:
                LOG.info("Stale analytics result discarded: %s", safe_failure_description(exc))
            return
        try:
            result = future.result()
        except ProcessingStopped:
            if self.shutdown.is_requested() or not self._owned(tp, item.token):
                return
            raise
        except InfrastructureUnavailable as exc:
            item.failures += 1
            item.retry_at = self.clock() + self.delay(item.failures, self.retry_settings)
            LOG.warning("Analytics partition pending: %s first_offset=%s failure=%s cause=%s",
                        tp, item.batch.records[0].source.offset, item.failures,
                        safe_failure_description(exc))
            return
        if self.shutdown.is_requested() or not self._owned(tp, item.token):
            return
        if (not isinstance(result, BatchResult) or result.next_offset != item.batch.next_offset
                or result.written < 0 or result.rejected < 0
                or result.written + result.rejected != len(item.batch.records)):
            raise InfrastructureUnavailable("Incomplete or inconsistent batch result")
        self.commit(self.consumer, tp, result.next_offset)
        self.on_progress()
        del self.pending[tp]
        if self._owned(tp, item.token):
            try:
                self.consumer.resume(tp)
            except (AssertionError, ValueError) as exc:
                raise InfrastructureUnavailable("Assignment changed while resuming") from exc

    def _dispatch(self):
        if self.active is not None or self.shutdown.is_requested():
            return
        for tp, item in self.pending.items():
            if (item.batch is not None and self._owned(tp, item.token)
                    and self.clock() >= item.retry_at):
                if item.failures:
                    notify_counter(self.observer, "infrastructure_retries", tp.topic)
                future = self.executor.submit(self.work, item.batch, item.cancelled)
                self.active = (tp, item, future)
                return

    def step(self):
        self._discard_revoked()
        self._seal_ready()
        self._poll()  # observe rebalances before consuming completed worker futures
        self._discard_revoked()
        self._seal_ready()
        self._complete()
        self._discard_revoked()
        self._dispatch()

    def run(self):
        try:
            while not self.shutdown.is_requested():
                self.step()
        finally:
            self.cancel()

    def cancel(self):
        for item in self.pending.values():
            item.cancelled.set()
        if self.active is not None:
            self.active[1].cancelled.set()
