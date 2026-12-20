"""GPS analytical quality, isolated candidate staging and versioned publication.

Single writer (the analytics scheduler in S6a.04). Windows are evaluated
against retained, deduplicated raw history before selecting output rows.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .ingest_version import IngestVersionClock

COLUMNS = (
    "event_id", "driver_id", "event_time", "latitude", "longitude",
    "speed_kmh", "gps_accuracy_m", "dq_flag", "ingest_version",
    "source_ingest_version",
)
PUBLISHED = "marts.fact_gps"
STAGING = "marts_staging.fact_gps"
COLUMN_SQL = ", ".join(COLUMNS)

# Haversine with the same radius, accuracy subtraction and 250 km/h bound
# as the operational gps_quality.py; here neighbour is chronological.
QUALIFIED_SQL = """
WITH
    canonical AS (
        SELECT event_id, driver_id, event_time, latitude, longitude, speed_kmh,
               gps_accuracy_m, ingest_version AS source_ingest_version
        FROM raw.gps_events FINAL
        WHERE event_time >= {retention:DateTime64(3, 'UTC')}
          AND event_time <= {cutoff:DateTime64(3, 'UTC')}
    ),
    history AS (
        SELECT *,
            row_number() OVER geo_window AS geo_rank,
            lagInFrame(event_time, 1) OVER geo_window AS prev_time,
            lagInFrame(latitude, 1) OVER geo_window AS prev_lat,
            lagInFrame(longitude, 1) OVER geo_window AS prev_lon,
            lagInFrame(gps_accuracy_m, 1) OVER geo_window AS prev_accuracy,
            maxOrNull(event_time) OVER arrival_window AS previous_max_time
        FROM canonical
        WINDOW
            geo_window AS (PARTITION BY driver_id ORDER BY event_time, event_id
                    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
            arrival_window AS (PARTITION BY driver_id ORDER BY source_ingest_version, event_id
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
    ),
    distance AS (
        SELECT *,
            2 * 6371000.0 * asin(sqrt(least(1.0, greatest(0.0,
                pow(sin((latitude - prev_lat) * pi() / 360.0), 2)
                + cos(prev_lat * pi() / 180.0) * cos(latitude * pi() / 180.0)
                * pow(sin((longitude - prev_lon) * pi() / 360.0), 2)
            )))) AS distance_m
        FROM history
    )
SELECT h.event_id AS event_id, h.driver_id AS driver_id, h.event_time AS event_time,
       h.latitude AS latitude, h.longitude AS longitude, h.speed_kmh AS speed_kmh,
       h.gps_accuracy_m AS gps_accuracy_m,
       arrayFilter(flag -> flag != '', [
           if(ifNull(h.event_time < h.previous_max_time, 0), 'LATE_EVENT', ''),
           if(h.geo_rank > 1 AND
              greatest(0.0, h.distance_m - ifNull(h.prev_accuracy, 0.0)
                       - ifNull(h.gps_accuracy_m, 0.0))
              > dateDiff('millisecond', h.prev_time, h.event_time) / 1000.0 * (250.0 / 3.6),
              'GPS_JUMP', ''),
           if(h.speed_kmh > 130.0 AND h.speed_kmh <= 250.0, 'ANOMALOUS_SPEED', ''),
           if(d.driver_id = 0, 'UNKNOWN_DRIVER', '')
       ]) AS dq_flag,
       {revision:UInt64} AS ingest_version,
       h.source_ingest_version AS source_ingest_version
FROM distance AS h
LEFT JOIN marts.v_dim_driver AS d ON h.driver_id = d.driver_id
"""

# Compare the staged snapshot to the durable, published logical facts. Missing
# rows, newer raw versions, changed flags (neighbour/dimension/replay) make the
# entire UTC day dirty. A partial failed publish is discovered on the next run.
DIRTY_DAYS_SQL = """
SELECT DISTINCT toDate(s.event_time, 'UTC') AS day
FROM marts_staging.fact_gps AS s
LEFT JOIN (SELECT event_id, driver_id, event_time, dq_flag, source_ingest_version
           FROM marts.fact_gps FINAL) AS f
    ON s.event_id = f.event_id AND s.driver_id = f.driver_id AND s.event_time = f.event_time
WHERE s.event_time < {recent:DateTime64(3, 'UTC')}
  AND (f.event_id = '' OR s.source_ingest_version != f.source_ingest_version OR s.dq_flag != f.dq_flag)
ORDER BY day
SETTINGS join_use_nulls = 0
"""


@dataclass(frozen=True)
class GPSResult:
    rows_written: int
    days: tuple
    mode: str


def _timestamp(dt):
    if not isinstance(dt, datetime) or dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Expected timezone-aware UTC cutoff")
    return dt.astimezone(timezone.utc).isoformat(sep=" ", timespec="milliseconds")[:23]


def _boundaries(now):
    now = now if now is not None else datetime.now(timezone.utc)
    _timestamp(now)  # validate before arithmetic
    now = now.astimezone(timezone.utc)
    return {
        "cutoff": _timestamp(now),
        "recent": _timestamp(now - timedelta(hours=24)),
        "retention": _timestamp(now - timedelta(days=90)),
    }


def _publish(client, mode, now):
    if mode not in ("rolling", "daily", "full"):
        raise ValueError("Unknown GPS rebuild mode")
    bounds = _boundaries(now)
    last = client.query(f"SELECT max(ingest_version) FROM {PUBLISHED}").result_rows[0][0]
    revision = IngestVersionClock(int(last or 0)).next()
    # Stage only rolling output, but evaluate the preceding neighbours against
    # all retained history. Daily/full privately stage all retained candidates.
    select = QUALIFIED_SQL
    if mode == "rolling":
        select += " WHERE h.event_time >= {recent:DateTime64(3, 'UTC')}"
    # Only internally typed timestamps and positive UInt64 revisions are
    # interpolated; no raw input or user-supplied SQL. Works for INSERT SELECT
    # without depending on client-side server-parameter support for INSERT.
    for name, value in bounds.items():
        select = select.replace("{"+name+":DateTime64(3, 'UTC')}",
                                f"toDateTime64('{value}', 3, 'UTC')")
    select = select.replace("{revision:UInt64}", f"toUInt64({revision})")
    client.command(f"TRUNCATE TABLE {STAGING} SYNC")
    client.command(f"INSERT INTO {STAGING} ({COLUMN_SQL}) " + select
                   + " SETTINGS join_use_nulls = 0, async_insert = 0")
    count, distinct, invalid = client.query(
        f"""SELECT count(), uniqExact(event_id),
        countIf(event_id = '' OR driver_id = 0 OR source_ingest_version = 0
                OR NOT isFinite(latitude) OR NOT isFinite(longitude)
                OR NOT isFinite(speed_kmh) OR abs(latitude) > 90 OR abs(longitude) > 180
                OR speed_kmh < 0 OR speed_kmh > 250)
        FROM {STAGING}"""
    ).result_rows[0]
    if count != distinct or invalid:
        raise RuntimeError(f"Invalid GPS candidate snapshot: rows={count}, distinct={distinct}, invalid={invalid}")

    where = ""
    if mode == "daily":
        days = tuple(row[0] for row in client.query(
            DIRTY_DAYS_SQL.replace("{recent:DateTime64(3, 'UTC')}",
                                   f"toDateTime64('{bounds['recent']}', 3, 'UTC')")
        ).result_rows)
        if not days:
            return GPSResult(0, (), mode)
        # Dates originate from typed ClickHouse Date values, not user input.
        days_sql = ", ".join(f"toDate('{day.isoformat()}')" for day in days)
        where = f" WHERE toDate(event_time, 'UTC') IN ({days_sql})"
    else:
        days = tuple(row[0] for row in client.query(
            f"SELECT DISTINCT toDate(event_time, 'UTC') FROM {STAGING} ORDER BY 1"
        ).result_rows)
    n = client.query(f"SELECT count() FROM {STAGING}" + where).result_rows[0][0]
    if n:
        client.command(f"INSERT INTO {PUBLISHED} ({COLUMN_SQL}) SELECT {COLUMN_SQL} FROM {STAGING}"
                       + where + " SETTINGS async_insert = 0")
    return GPSResult(n, days, mode)


def rebuild_recent(client, now=None):
    """Recompute positions in the last 24 hours."""
    return _publish(client, "rolling", now)


def rebuild_late_days(client, now=None):
    """Recompute entire UTC days with old missing/changed logical facts."""
    return _publish(client, "daily", now)


def rebuild_all(client, now=None):
    """Explicit full rebuild of the retained, non-future GPS history."""
    return _publish(client, "full", now)
