"""Pure synthetic order business data, without PostgreSQL or Kafka."""
from decimal import Decimal

# Zone de Casablanca, cohérent avec gps-simulator.
LAT_RANGE = (33.55, 33.60)
LON_RANGE = (-7.65, -7.55)


def generate_order_data(rng, merchant_ids, zone_ids, profile_type):
    """Pure generation, separated from the SQL writer."""
    return (
        rng.randint(1000, 9999), rng.choice(merchant_ids), rng.choice(zone_ids),
        Decimal(rng.randint(1000, 50000)) / Decimal(100),
        rng.randint(30, 60) if profile_type != "slow_delivery" else 2,
        round(rng.uniform(*LAT_RANGE), 6), round(rng.uniform(*LON_RANGE), 6),
        round(rng.uniform(*LAT_RANGE), 6), round(rng.uniform(*LON_RANGE), 6),
    )
