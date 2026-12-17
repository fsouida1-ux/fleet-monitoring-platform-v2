"""Append-only technical measurements; transaction ownership belongs to callers."""
import json
import math

SEVERITIES = ("INFO", "WARNING", "ERROR", "ALERT")


def emit_metric(cur, name, value=None, tags=None, severity="INFO", measured_at=None):
    """NULL value means unavailable/not applicable, never an invented zero."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("metric name must be nonblank")
    if value is not None and (isinstance(value, bool) or
                              not isinstance(value, (int, float)) or
                              not math.isfinite(value)):
        raise ValueError("metric value must be finite or None")
    if severity not in SEVERITIES:
        raise ValueError("invalid severity")
    if tags is None:
        tags = {}
    if not isinstance(tags, dict):
        raise ValueError("metric tags must be an object")
    if measured_at is not None and (measured_at.tzinfo is None or
                                    measured_at.utcoffset() is None):
        raise ValueError("measured_at must have a timezone")
    cur.execute("""INSERT INTO technical.pipeline_metrics(metric_name,value,tags,severity,measured_at)
        VALUES (%s,%s,%s,%s,COALESCE(%s,clock_timestamp()))""",
        (name, value, json.dumps(tags, allow_nan=False), severity, measured_at))
