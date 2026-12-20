"""Deterministic, bounded seven-day GPS sampling for the demo."""
from datetime import timedelta, timezone
from uuid import NAMESPACE_URL, uuid5


def historical_positions(generator_type, seed, start, drivers):
    """Reuse the GPS generator's short local paths; sample them hourly.
    Speed is instantaneous, not the average speed between hourly observations.
    Reset the synthetic route daily, across a one-hour observation gap.
    """
    for day in range(7):
        beginning = start + timedelta(days=day)
        generator = generator_type(f"{seed}:{day}", beginning, 60, 0,
                                   driver_ids=drivers, inactive_after=None)
        for hour in range(24):
            for event in generator.next_batch():
                yield dict(event, event_time=(beginning + timedelta(hours=hour)).isoformat())


def recent_positions(now, positions, *, faults=False):
    """Stationary valid updates at latest accepted coordinates; optional controlled faults."""
    now = now.astimezone(timezone.utc)
    for driver, lat, lon in positions:
        def event(label, at, **kwargs):
            body = dict(event_id=str(uuid5(NAMESPACE_URL, f"s702:{driver}:{at.isoformat()}:{label}")),
                        schema_version=2, event_type="GPS_UPDATE", driver_id=driver,
                        latitude=float(lat), longitude=float(lon), speed_kmh=0.0,
                        gps_accuracy_m=8.0, event_time=at.isoformat())
            body.update(kwargs)
            return body
        # Use a fresh event as the baseline before controlled out-of-order or jump.
        yield event("normal", now - timedelta(seconds=3))
        if faults:
            yield event("speed", now - timedelta(seconds=2), speed_kmh=160.0)
            yield event("late", now - timedelta(seconds=4))
            yield event("jump", now - timedelta(seconds=1), latitude=float(lat) + 0.5)
        yield event("current", now)


def daily_order_counts(total, start):
    """Weekday-dependent synthetic demand; allocate exactly total orders."""
    if total < 7:
        raise ValueError("At least one order per day required")
    weights = (10, 11, 12, 13, 16, 21, 17)
    values = [weights[(start.weekday() + day) % 7] for day in range(7)]
    counts = [1 + (total - 7) * w // sum(values) for w in values]
    remaining = total - sum(counts)
    # Stable largest-remainder rounding; no order lost.
    ranked = sorted(range(7), key=lambda i: ((total - 7) * values[i] % sum(values), -i), reverse=True)
    for i in ranked[:remaining]:
        counts[i] += 1
    return counts
