"""Operational GPS plausibility, independent of PostgreSQL/Kafka."""
from math import asin, cos, radians, sin, sqrt


def distance_m(lat1, lon1, lat2, lon2):
    dlat, dlon = radians(lat2 - lat1), radians(lon2 - lon1)
    a = sin(dlat / 2)**2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon / 2)**2
    return 2 * 6_371_000 * asin(sqrt(min(1.0, max(0.0, a))))


def is_impossible_jump(position, previous):
    """Compare to last accepted point (also for late observations).

    Subtract both accuracy radii; missing historical precision contributes zero.
    Equal timestamps permit only overlapping uncertainty circles.
    """
    if previous is None:
        return False
    lat, lon, at, accuracy = previous
    elapsed = abs((position["recorded_at"] - at).total_seconds())
    distance = distance_m(float(lat), float(lon), position["latitude"], position["longitude"])
    minimum = max(0.0, distance - float(accuracy or 0) - (position["gps_accuracy_m"] or 0))
    return minimum > elapsed * (250 / 3.6)
