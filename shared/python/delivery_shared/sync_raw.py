"""Incremental PostgreSQL -> ClickHouse for append-only alert/metric history.

The durable cursor is derived from ClickHouse; a bounded overlap catches
transactions committing out of order. IDs are only keyset pagination ties,
never a cross-run high-water mark. The caller owns scheduling/transactions.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from uuid import UUID

from .ingest_version import IngestVersionClock


@dataclass(frozen=True)
class SyncSettings:
    overlap_minutes: int = 5
    batch_max_rows: int = 1000

    def __post_init__(self):
        if type(self.overlap_minutes) is not int or self.overlap_minutes < 1:
            raise ValueError("SYNC_OVERLAP_MINUTES must be positive")
        if type(self.batch_max_rows) is not int or not 1 <= self.batch_max_rows <= 100000:
            raise ValueError("SYNC_BATCH_MAX_ROWS must be between 1 and 100000")

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        return cls(int(env.get("SYNC_OVERLAP_MINUTES", "5")),
                   int(env.get("SYNC_BATCH_MAX_ROWS", "1000")))


@dataclass(frozen=True)
class Stream:
    target: str
    columns: tuple
    select: str
    timestamp: str
    identity: str
    date_index: int
    id_index: int


ALERTS = Stream(
    "raw.alert_events",
    ("alert_id", "change_id", "alert_type", "driver_id", "order_id",
     "status", "changed_at", "reason", "ingest_version"),
    """SELECT c.alert_id,c.change_id,a.alert_type,a.driver_id,a.order_id,
        c.status,c.changed_at,c.reason
        FROM alert_state_changes c JOIN alerts a USING(alert_id)""",
    "c.changed_at", "c.change_id", 6, 1,
)
METRICS = Stream(
    "raw.pipeline_metrics",
    ("metric_id", "metric_name", "measured_at", "value", "tags", "severity",
     "ingest_version"),
    """SELECT metric_id,metric_name,measured_at,value,tags,severity
        FROM technical.pipeline_metrics""",
    "measured_at", "metric_id", 2, 0,
)


@dataclass(frozen=True)
class SyncResult:
    rows_written: int
    batches_written: int


def _utc(value, *, clickhouse=False):
    if not isinstance(value, datetime):
        raise ValueError("Expected a timestamp")
    # The raw ClickHouse schema explicitly uses UTC; some driver versions
    # return a naive datetime for UTC. PostgreSQL timestamptz must be aware.
    if value.tzinfo is None or value.utcoffset() is None:
        if not clickhouse:
            raise ValueError("PostgreSQL timestamp must be timezone-aware")
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _stamp(row, stream, version):
    values = list(row)
    values[stream.date_index] = _utc(values[stream.date_index])
    if stream is ALERTS:
        values[0] = UUID(str(values[0]))
    else:
        tags = values[4]
        if not isinstance(tags, dict):
            raise ValueError("Metric tags must be a JSON object")
        values[4] = json.dumps(tags, ensure_ascii=False, allow_nan=False,
                               sort_keys=True, separators=(",", ":"))
    return tuple(values) + (version,)


def sync_stream(cur, client, stream, settings=SyncSettings()):
    """Reread from max durable timestamp minus overlap, or all on first run.

    Page by the full PostgreSQL timestamp and identity (microsecond precision),
    even though ClickHouse timestamps have millisecond precision. Bound the
    cycle at PostgreSQL's clock. If an insert fails, raise; the later cycle
    derives its cursor from durable ClickHouse rows, not a local checkpoint.
    """
    if stream not in (ALERTS, METRICS):
        raise ValueError("Unrecognized raw synchronization stream")
    date_column = stream.columns[stream.date_index]
    max_at, max_version = client.query(
        f"SELECT maxOrNull({date_column}), max(ingest_version) FROM {stream.target}"
    ).result_rows[0]
    lower = (_utc(max_at, clickhouse=True) - timedelta(minutes=settings.overlap_minutes)
             if max_at is not None else None)
    clock = IngestVersionClock(int(max_version or 0))
    cur.execute("SELECT clock_timestamp()")
    upper = _utc(cur.fetchone()[0])
    last = None
    written, batches = 0, 0
    while True:
        predicates = [f"{stream.timestamp} <= %s"]
        args = [upper]
        if lower is not None:
            predicates.append(f"{stream.timestamp} >= %s")
            args.append(lower)
        if last is not None:
            predicates.append(f"({stream.timestamp},{stream.identity}) > (%s,%s)")
            args.extend(last)
        args.append(settings.batch_max_rows)
        cur.execute(
            stream.select + " WHERE " + " AND ".join(predicates)
            + f" ORDER BY {stream.timestamp},{stream.identity} LIMIT %s",
            tuple(args),
        )
        rows = cur.fetchall()
        if not rows:
            break
        # Do not advance the in-memory page cursor before confirmed insertion.
        stamped = [_stamp(row, stream, clock.next()) for row in rows]
        client.insert(stream.target, stamped, column_names=list(stream.columns),
                      settings={"async_insert": 0})
        written += len(rows)
        batches += 1
        last_row = rows[-1]
        last = (last_row[stream.date_index], last_row[stream.id_index])
        if len(rows) < settings.batch_max_rows:
            break
    return SyncResult(written, batches)
