"""Pure calculations for a bounded performance campaign."""
import math


def latency_summary(values):
    if not values or any(v is None or not math.isfinite(v) or v < 0 for v in values):
        raise ValueError("Latency values must be finite and nonnegative; check clocks")
    ordered = sorted(values)
    def percentile(p):
        return round(ordered[math.ceil(p * len(ordered)) - 1], 3)
    return {"count": len(ordered), "p50_ms": percentile(.5),
            "p95_ms": percentile(.95), "p99_ms": percentile(.99),
            "max_ms": round(ordered[-1], 3)}


def throughput(total, elapsed):
    if total <= 0 or not math.isfinite(elapsed) or elapsed <= 0:
        raise ValueError("Positive count and duration required")
    return round(total / elapsed, 3)


def lag_summary(rows):
    """No NULL or expired offsets silently treated as caught up."""
    if not rows or any(v is None or tags["status"] not in ("OK", "UNCOMMITTED_EARLIEST")
                       for v, tags in rows):
        return None
    return {"lag": sum(v for v, _ in rows),
            "ends": {topic: sum(tags["end_offset"] for _, tags in rows if tags["topic"] == topic)
                     for topic in ("orders-events", "gps-events")}}
