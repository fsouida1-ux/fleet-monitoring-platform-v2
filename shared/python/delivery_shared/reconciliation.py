"""Fixed-cutoff PG/CH reconciliation; legacy coverage and immature data are separate."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import logging
import math

from .pipeline_metrics import emit_metric

LOG = logging.getLogger(__name__)
MS = timedelta(milliseconds=1)
DAY = timedelta(days=1)

PG_ORDERS = """SELECT DISTINCT ON (h.order_id) h.order_id,h.event_seq,h.status,o.amount,o.currency
    FROM order_status_history h JOIN orders o ON o.order_id=h.order_id
    WHERE h.event_time < %s AND h.schema_version=2 AND NOT h.legacy_order
    ORDER BY h.order_id,h.event_seq DESC"""
CH_ORDERS = """SELECT order_id,event_seq,status,amount,currency FROM (
    SELECT order_id,event_seq,status,amount,currency,
        row_number() OVER (PARTITION BY order_id ORDER BY event_seq DESC NULLS LAST,
            event_time DESC,event_id DESC) AS rn
    FROM raw.order_events FINAL
    WHERE schema_version=2 AND NOT legacy_order AND event_time <= {cutoff:DateTime64(3,'UTC')}
) WHERE rn=1"""
# GPS_JUMP is a valid input event rejected only by the operational plausibility rule.
# Its original business timestamp is in the validated payload, not received_at.
PG_GPS = """WITH observations AS (
    SELECT event_id,recorded_at AS event_time FROM driver_positions
    UNION ALL
    SELECT event_id,COALESCE(raw_payload->>'event_time',raw_payload->>'timestamp')::timestamptz
    FROM invalid_events WHERE topic='gps-events' AND reason='GPS_JUMP'
)
SELECT event_id FROM observations WHERE event_time >= %s AND event_time < %s"""


def utc_ms(value):
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timezone-aware datetime required")
    value = value.astimezone(timezone.utc)
    return value.replace(microsecond=value.microsecond // 1000 * 1000)


def ch_time(value):
    return utc_ms(value).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def seconds(later, earlier):
    if earlier is None or later is None:
        return None
    return (utc_ms(later) - utc_ms(earlier)).total_seconds()


@dataclass(frozen=True)
class Watermark:
    cutoff: datetime
    seconds: int
    unavailable: tuple


def watermark(now, latest, mart_interval=300, job_duration=0, minimum=900):
    now = utc_ms(now)
    if (type(mart_interval) is not int or mart_interval <= 0
            or type(minimum) is not int or minimum <= 0
            or not math.isfinite(job_duration) or job_duration < 0):
        raise ValueError("invalid watermark settings")
    ages = [max(0, seconds(now, stamp)) for stamp in latest.values() if stamp is not None]
    delay = max(minimum, math.ceil(max(ages, default=0) + mart_interval + job_duration))
    return Watermark(now - timedelta(seconds=delay), delay,
                     tuple(name for name, stamp in latest.items() if stamp is None))


def order_diff(pg_rows, ch_rows):
    """Compare identity plus status/sequence/amount, with exact Decimal MAD sums."""
    pg = {row[0]: tuple(row[1:]) for row in pg_rows}
    ch = {row[0]: tuple(row[1:]) for row in ch_rows}

    def totals(rows):
        gross = sum((r[2] for r in rows.values() if r[2] is not None and r[3]=="MAD"), Decimal(0))
        net = sum((r[2] for r in rows.values() if r[2] is not None and r[3]=="MAD"
                   and r[1] is not None and r[1]!="CANCELLED"), Decimal(0))
        return gross, net

    return {
        "pg_count": len(pg), "ch_count": len(ch),
        "missing": len(pg.keys()-ch.keys()), "extra": len(ch.keys()-pg.keys()),
        "different": sum(pg[k]!=ch[k] for k in pg.keys() & ch.keys()),
        "duplicates": len(pg_rows)-len(pg)+len(ch_rows)-len(ch),
        "pg_gross": totals(pg)[0], "ch_gross": totals(ch)[0],
        "pg_net": totals(pg)[1], "ch_net": totals(ch)[1],
    }


def gps_diff(pg_ids, ch_ids):
    pg, ch = set(pg_ids)-{None}, set(ch_ids)-{None}
    return {"pg_count": len(pg), "ch_count": len(ch),
            "missing": len(pg-ch), "extra": len(ch-pg),
            "duplicates": len(pg_ids)-pg_ids.count(None)-len(pg)+len(ch_ids)-ch_ids.count(None)-len(ch),
            "pg_legacy_without_id": pg_ids.count(None)}


def _pg(cur, sql, args=()):
    cur.execute(sql, args)
    return cur.fetchall()


def _ch(client, sql, **params):
    return client.query(sql, parameters=params).result_rows


def _ch_utc(value):
    # DateTime64 columns explicitly declare UTC; driver may return naive UTC.
    return None if value is None else value.replace(tzinfo=timezone.utc) if value.tzinfo is None else utc_ms(value)


def _latest(client, table):
    # argMax ties observed ingestion to the same row's event timestamp.
    return tuple(_ch_utc(v) for v in _ch(client, f"""SELECT maxOrNull(received_at),
        argMaxOrNull(event_time,tuple(received_at,ingest_version)) FROM {table} FINAL""")[0])


def _metric(cur, now, name, value, tags, severity="INFO"):
    emit_metric(cur, name, value, tags, severity, now)


def reconcile(cur, client, now=None, *, mart_interval=300, job_duration=None, minimum=900):
    """Read the same event-time window, never repair source data; caller commits metrics."""
    now = utc_ms(now or datetime.now(timezone.utc))
    if job_duration is None:
        job_duration = _pg(cur, """SELECT COALESCE(max(value),0) FROM (
            SELECT DISTINCT ON (tags->>'job') value FROM technical.pipeline_metrics
            WHERE metric_name='job_execution' AND tags->>'status'='SUCCESS'
                AND tags->>'job' IN ('analytics_deliveries_mart','analytics_alerts_mart',
                    'analytics_gps_mart','analytics_gps_late_days','analytics_reconciliation')
                AND measured_at <= %s AND value IS NOT NULL
            ORDER BY tags->>'job',measured_at DESC,metric_id DESC
        ) AS latest""", (now,))[0][0]
    latest = {stream: _latest(client, table) for stream, table in
              (("orders","raw.order_events"),("gps","raw.gps_events"))}
    wm = watermark(now, {k:v[0] for k,v in latest.items()}, mart_interval, job_duration, minimum)
    t, start = wm.cutoff, wm.cutoff - 7*DAY
    bound = ch_time(t)
    tags = {"cutoff": t.isoformat(), "watermark_seconds": wm.seconds}
    _metric(cur, now, "analytics_reconciliation_watermark_seconds", wm.seconds, tags)
    _metric(cur, now, "analytics_reconciliation_previous_job_seconds", float(job_duration), tags)
    pg_orders = _pg(cur, PG_ORDERS, (t+MS,))
    ch_orders = _ch(client, CH_ORDERS, cutoff=bound)
    orders = order_diff(pg_orders, ch_orders)
    orders["pg_legacy_count"] = _pg(cur, """SELECT count(DISTINCT order_id)
        FROM order_status_history WHERE legacy_order AND event_time < %s""", (t+MS,))[0][0]
    orders["ch_legacy_count"] = _ch(client, """SELECT uniqExact(order_id) FROM raw.order_events FINAL
        WHERE legacy_order AND event_time <= {cutoff:DateTime64(3,'UTC')}""", cutoff=bound)[0][0]
    orders["pg_immature_events"] = _pg(cur, """SELECT count(*) FROM order_status_history
        WHERE schema_version=2 AND NOT legacy_order AND event_time >= %s AND event_time < %s""",
        (t+MS, now+MS))[0][0]
    orders["ch_immature_events"] = _ch(client, """SELECT count() FROM raw.order_events FINAL
        WHERE schema_version=2 AND NOT legacy_order AND event_time > {cutoff:DateTime64(3,'UTC')}
        AND event_time <= {now:DateTime64(3,'UTC')}""", cutoff=bound, now=ch_time(now))[0][0]
    # Empty raw streams are not proof of successful end-to-end delivery.
    order_status = ("MISMATCH" if any(orders[k] for k in ("missing","extra","different","duplicates"))
                    else "UNAVAILABLE" if "orders" in wm.unavailable else "MATCH")
    gps = None
    gps_status = "UNAVAILABLE"
    # Neither CH TTL nor the PG quarantine retention can certify expired windows.
    if start >= now - 30*DAY:  # PG quarantine retention is shorter than CH raw TTL
        pg_ids = [r[0] for r in _pg(cur, PG_GPS, (start,t+MS))]
        ch_ids = [r[0] for r in _ch(client, """SELECT event_id FROM raw.gps_events FINAL
            WHERE event_time >= {start:DateTime64(3,'UTC')} AND event_time <= {cutoff:DateTime64(3,'UTC')}""",
            start=ch_time(start), cutoff=bound)]
        gps = gps_diff(pg_ids,ch_ids)
        gps["pg_immature_events"] = len(_pg(cur, PG_GPS, (t+MS,now+MS)))
        gps["ch_immature_events"] = _ch(client, """SELECT count() FROM raw.gps_events FINAL
            WHERE event_time > {cutoff:DateTime64(3,'UTC')} AND event_time <= {now:DateTime64(3,'UTC')}""",
            cutoff=bound, now=ch_time(now))[0][0]
        gps_status = ("MISMATCH" if any(gps[k] for k in ("missing","extra","duplicates"))
                      else "UNAVAILABLE" if "gps" in wm.unavailable else "MATCH")
    for stream, report, status in (("orders",orders,order_status),("gps",gps,gps_status)):
        stream_tags = {**tags, "stream":stream, "status":status}
        severity = "ALERT" if status=="MISMATCH" else "WARNING" if status=="UNAVAILABLE" else "INFO"
        _metric(cur, now, "analytics_reconciliation_match",
                None if status=="UNAVAILABLE" else int(status=="MATCH"), stream_tags, severity)
        for key, value in (report or {}).items():
            # Decimal exactness is retained in comparison; metric storage is double.
            _metric(cur, now, "analytics_reconciliation_"+key, float(value), stream_tags)
        if severity == "ALERT":
            LOG.error("analytics reconciliation stream=%s status=%s cutoff=%s",stream,status,t)
        elif severity == "WARNING":
            LOG.warning("analytics reconciliation stream=%s status=%s cutoff=%s",stream,status,t)
    measure_freshness(cur, client, now, latest=latest)
    return {"watermark":wm,"orders":orders,"gps":gps,
            "orders_status":order_status,"gps_status":gps_status}


def measure_freshness(cur, client, now, *, streams=("orders", "gps"), latest=None):
    """Observe source ingestion coverage after publication, not row publication latency."""
    if any(stream not in ("orders", "gps") for stream in streams):
        raise ValueError("Unknown freshness stream")
    now = utc_ms(now)
    for stream in streams:
        if stream == "orders":
            mart = _ch(client, "SELECT maxOrNull(received_at) FROM marts.fact_deliveries")[0][0]
            table = "raw.order_events"
        else:
            mart = _ch(client, """SELECT maxOrNull(r.received_at) FROM (SELECT * FROM raw.gps_events FINAL) r
                INNER JOIN (SELECT * FROM marts.fact_gps FINAL) f
                ON r.event_id=f.event_id AND r.driver_id=f.driver_id AND r.event_time=f.event_time
                AND r.ingest_version=f.source_ingest_version""")[0][0]
            table = "raw.gps_events"
        mart_latest = _ch_utc(mart)
        received, event = latest[stream] if latest is not None else _latest(client, table)
        for key, value in (("event_to_ingestion", seconds(received, event)),
                           ("raw_age", seconds(now, received)),
                           ("mart_coverage_age", seconds(now, mart_latest)),
                           ("raw_to_mart_coverage_gap", seconds(received, mart_latest))):
            _metric(cur, now, "analytics_freshness_"+key+"_seconds", value, {"stream":stream},
                    "WARNING" if value is None or value<0 else "INFO")
