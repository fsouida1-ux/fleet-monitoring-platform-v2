"""Pure GPS simulation: no clock reads, network, database or sleeps."""
from datetime import datetime, timedelta, timezone
from math import cos, radians, isfinite
from random import Random
from uuid import NAMESPACE_URL, uuid5


class GPSGenerator:
    def __init__(self, seed: str, start: datetime, interval: float = 1.0,
                 fault_probability: float = 0.08, *, driver_ids=None, inactive_after=30):
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("start must have a timezone")
        if not isfinite(interval) or interval <= 0 or not 0 <= fault_probability <= 1:
            raise ValueError("invalid GPS interval or fault probability")
        self.start = start.astimezone(timezone.utc)
        self.interval = float(interval)
        self.probability = float(fault_probability)
        self.rng = Random(seed)
        self.namespace = uuid5(NAMESPACE_URL, f"fleet-gps-v2:{seed}:{self.start.isoformat()}:{self.interval}:{self.probability}")
        ids = (1, 2, 3) if driver_ids is None else tuple(driver_ids)
        if not ids or len(set(ids)) != len(ids) or any(type(i) is not int or not 0 < i <= 2**31-1 for i in ids):
            raise ValueError("invalid driver IDs")
        if driver_ids is not None:
            self.namespace = uuid5(self.namespace, str(ids))
        self.inactive_after = inactive_after
        self.positions = {i: (33.5731, -7.5898) for i in ids}
        self.tick = 0

    def next_batch(self) -> list[dict]:
        """One tick per active driver, plus optional duplicate observations."""
        at = self.start + timedelta(seconds=self.tick * self.interval)
        batch = []
        for driver_id, (lat, lon) in self.positions.items():
            # Preserve the MVP inactive-driver scenario (~30 simulated seconds).
            if driver_id == 3 and self.inactive_after is not None and self.tick * self.interval >= self.inactive_after:
                continue
            speed = self.rng.uniform(20, 55)
            distance = speed / 3.6 * self.interval
            lat += self.rng.uniform(-1, 1) * distance / 111_320
            lon += self.rng.uniform(-1, 1) * distance / (111_320 * cos(radians(lat)))
            self.positions[driver_id] = lat, lon
            event = dict(event_id=str(uuid5(self.namespace, f"{self.tick}:{driver_id}")),
                         schema_version=2, event_type="GPS_UPDATE", driver_id=driver_id,
                         latitude=round(lat, 6), longitude=round(lon, 6),
                         speed_kmh=round(speed, 2), gps_accuracy_m=8.0,
                         event_time=at.isoformat())
            fault = self.rng.choice(("duplicate", "late", "jump", "speed", "invalid", "coordinates", "unknown_driver", "unknown_schema")) if self.rng.random() < self.probability else None
            if fault == "late" and self.tick >= 2:
                event["event_time"] = (at - timedelta(seconds=2 * self.interval)).isoformat()
            elif fault == "jump" and self.tick > 0:
                event["latitude"] += 0.5
            elif fault == "speed":
                event["speed_kmh"] = 160.0
            elif fault == "invalid":
                event["speed_kmh"] = -5.0
            elif fault == "coordinates":
                event["latitude"] = 91.0
            elif fault == "unknown_driver":
                event["driver_id"] = 2_000_000_000 + driver_id % 100_000_000
            elif fault == "unknown_schema":
                event["schema_version"] = 999
            batch.append(event)
            if fault == "duplicate":
                batch.append(event.copy())
        self.tick += 1
        return batch
