"""Full SCD1-style reference reloads with versioned tombstones."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from .ingest_version import IngestVersionClock


@dataclass(frozen=True)
class Dimension:
    table: str
    columns: tuple
    source_sql: str
    unknown: tuple


DRIVER = Dimension("marts.dim_driver", ("driver_id", "name", "status", "vehicle_type"),
                   "SELECT driver_id,name,status,vehicle_type FROM drivers ORDER BY driver_id",
                   (0, "UNKNOWN_DRIVER", None, None))
MERCHANT = Dimension("marts.dim_merchant", ("merchant_id", "name"),
                     "SELECT merchant_id,name FROM merchants ORDER BY merchant_id",
                     (0, "UNKNOWN_MERCHANT"))
ZONE = Dimension("marts.dim_zone", ("zone_id", "name"),
                 "SELECT zone_id,name FROM zones ORDER BY zone_id",
                 (0, "UNKNOWN_ZONE"))
DIMENSIONS = (DRIVER, MERCHANT, ZONE)
MAX_DB_ID = 2**31 - 1


def plan_dimension(spec, source, existing, version):
    """Pure full-snapshot diff: refresh each source row, tombstone disappeared IDs.

    The complete snapshot must be loaded successfully before calling this.
    No guessed enrichment. Deleted rows keep their former attributes.
    """
    if spec not in DIMENSIONS:
        raise ValueError("Unknown dimension")
    source_by_id = {}
    for row in source:
        row = tuple(row)
        if (len(row) != len(spec.columns) or type(row[0]) is not int
                or not 0 < row[0] <= MAX_DB_ID or row[0] in source_by_id):
            raise ValueError("Invalid or duplicate source business identity")
        if not isinstance(row[1], str):
            raise ValueError("Missing reference name")
        source_by_id[row[0]] = row
    existing_by_id = {}
    for row in existing:
        row = tuple(row)
        if len(row) != len(spec.columns) + 2 or row[0] in existing_by_id:
            raise ValueError("Expected unique FINAL dimension rows")
        if row[-2] not in (0, 1):
            raise ValueError("Invalid tombstone")
        existing_by_id[row[0]] = row
    rows = [spec.unknown + (0, version)]
    rows.extend(row + (0, version) for row in source_by_id.values())
    # Skip already deleted IDs; a later reappearance automatically writes a live version.
    rows.extend(row[:-2] + (1, version) for identity, row in existing_by_id.items()
                if identity != 0 and identity not in source_by_id and row[-2] == 0)
    return rows


def reload_dimension(cur, client, spec):
    if spec not in DIMENSIONS:
        raise ValueError("Unknown dimension")
    cur.execute(spec.source_sql)
    source = cur.fetchall()  # small reference tables; do not publish a partial snapshot
    columns = spec.columns + ("is_deleted", "version")
    existing = client.query(f"SELECT {', '.join(columns)} FROM {spec.table} FINAL").result_rows
    version = IngestVersionClock(max((row[-1] for row in existing), default=0)).next()
    rows = plan_dimension(spec, source, existing, version)
    client.insert(spec.table, rows, column_names=list(columns), settings={"async_insert": 0})
    return len(rows)


DATE_COLUMNS = ("date", "year", "month", "day", "weekday")
# All date roles used in the raw data; extend automatically rather than losing old facts.
DATE_SOURCES = (
    ("raw.order_events", ("event_time", "created_at", "promised_at", "assigned_at", "delivered_at")),
    ("raw.gps_events", ("event_time",)),
    ("raw.alert_events", ("changed_at",)),
)


def date_bounds(client, today):
    low, high = date(today.year, 1, 1), date(today.year + 1, 12, 31)
    for table, cols in DATE_SOURCES:
        aggregates = ", ".join(f"minOrNull(toDate32({col})), maxOrNull(toDate32({col}))"
                               for col in cols)
        values = client.query(f"SELECT {aggregates} FROM {table}").result_rows[0]
        for lo, hi in zip(values[::2], values[1::2]):
            if lo is not None:
                low = min(low, lo)
            if hi is not None:
                high = max(high, hi)
    return low, high


def date_rows(start, end, existing):
    if type(start) is not date or type(end) is not date or end < start:
        raise ValueError("Invalid calendar bounds")
    if start < date(1900, 1, 1) or end > date(2299, 12, 31):
        raise ValueError("Date beyond supported Date32 calendar")
    for index in range((end - start).days + 1):
        day = start + timedelta(days=index)
        if day not in existing:
            yield (day, day.year, day.month, day.day, day.isoweekday())


def reload_dates(client, today=None):
    # A single scheduler job owns the calendar; no concurrent writers.
    today = today if today is not None else datetime.now(timezone.utc).date()
    start, end = date_bounds(client, today)
    present = client.query("SELECT date FROM marts.dim_date").result_rows
    existing = {row[0] for row in present}
    if len(existing) != len(present):
        raise RuntimeError("dim_date already contains duplicate dates")
    batch, written = [], 0
    for row in date_rows(start, end, existing):
        batch.append(row)
        if len(batch) == 1000:
            client.insert("marts.dim_date", batch, column_names=list(DATE_COLUMNS),
                          settings={"async_insert": 0})
            written += len(batch)
            batch = []
    if batch:
        client.insert("marts.dim_date", batch, column_names=list(DATE_COLUMNS),
                      settings={"async_insert": 0})
        written += len(batch)
    return written
