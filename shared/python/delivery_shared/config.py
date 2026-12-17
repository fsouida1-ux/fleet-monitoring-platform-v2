"""
Configuration partagée des services Python.

Les variables d'environnement sont prioritaires sur le fichier .env.
Les paramètres sont validés avant leur utilisation par les services.
"""

import math
import os
from urllib.parse import quote

from dotenv import load_dotenv


load_dotenv(override=False)


class ConfigurationError(ValueError):
    """Configuration absente ou invalide."""


def _get_required(name: str) -> str:
    """Retourne une variable obligatoire et non vide."""
    value = os.getenv(name)

    if value is None or not value.strip():
        raise ConfigurationError(
            f"{name} must be defined and non-empty"
        )

    return value


def _get_positive_int(name: str, default: int) -> int:
    """Retourne un entier strictement positif."""
    raw_value = os.getenv(name, str(default))

    try:
        value = int(raw_value)
    except ValueError:
        raise ConfigurationError(
            f"{name} must be a positive integer"
        ) from None

    if value <= 0:
        raise ConfigurationError(
            f"{name} must be a positive integer"
        )

    return value


def _get_positive_float(name: str, default: float) -> float:
    """Retourne un nombre fini et strictement positif."""
    raw_value = os.getenv(name, str(default))

    try:
        value = float(raw_value)
    except ValueError:
        raise ConfigurationError(
            f"{name} must be a finite positive number"
        ) from None

    if not math.isfinite(value) or value <= 0:
        raise ConfigurationError(
            f"{name} must be a finite positive number"
        )

    return value


def get_postgres_dsn() -> str:
    """Construit une URI de connexion PostgreSQL valide."""
    user = quote(_get_required("POSTGRES_USER"), safe="")
    password = quote(_get_required("POSTGRES_PASSWORD"), safe="")
    db = quote(_get_required("POSTGRES_DB"), safe="")

    host = os.getenv("POSTGRES_HOST", "localhost").strip()

    if not host:
        raise ConfigurationError(
            "POSTGRES_HOST must be non-empty"
        )

    port = _get_positive_int("POSTGRES_PORT", 5432)

    if port > 65535:
        raise ConfigurationError(
            "POSTGRES_PORT must be between 1 and 65535"
        )

    # IPv6 addresses must be enclosed in brackets in a URI.
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"

    return f"postgresql://{user}:{password}@{host}:{port}/{db}"


def get_kafka_bootstrap_servers() -> str:
    """Retourne les adresses des brokers Kafka."""
    return _get_required("KAFKA_BOOTSTRAP_SERVERS").strip()


def get_speed_threshold_kmh() -> float:
    """Seuil de vitesse déclenchant une alerte ANOMALOUS_SPEED."""
    return _get_positive_float("GPS_SPEED_THRESHOLD_KMH", 130.0)


def get_driver_inactive_minutes() -> int:
    """Seuil d'inactivité d'un livreur, en minutes."""
    return _get_positive_int("DRIVER_INACTIVE_MINUTES", 5)


def get_delivery_delay_minutes() -> int:
    """Seuil de retard d'une commande, en minutes."""
    return _get_positive_int("DELIVERY_DELAY_MINUTES", 45)


def get_metrics_interval_seconds() -> int:
    """Intervalle d'agrégation des métriques, en secondes."""
    return _get_positive_int("METRICS_INTERVAL_SECONDS", 30)


def get_outbox_poll_interval_seconds() -> int:
    """Intervalle de lecture de l'Outbox, en secondes."""
    return _get_positive_int("OUTBOX_POLL_INTERVAL_SECONDS", 2)


def get_consumer_retry_settings():
    """Read S3.02 consumer settings (three retry delays, then health check)."""
    from delivery_shared.retry_policy import RetrySettings

    try:
        delays = tuple(float(part) for part in
                       os.getenv("CONSUMER_RETRY_DELAYS_SECONDS", "1,2,4").split(","))
        if len(delays) != 3:
            raise ValueError("Exactly three event retry delays required")
        return RetrySettings(
            event_delays=delays,
            jitter_ratio=float(os.getenv("CONSUMER_RETRY_JITTER_RATIO", "0.2")),
            infrastructure_initial=float(os.getenv("CONSUMER_INFRA_INITIAL_SECONDS", "1")),
            infrastructure_cap=float(os.getenv("CONSUMER_INFRA_MAX_SECONDS", "60")),
        )
    except ValueError as exc:
        raise ConfigurationError("Invalid consumer retry settings") from exc



def get_consumer_db_timeouts():
    lock = _get_positive_int("CONSUMER_DB_LOCK_TIMEOUT_MS", 2000)
    statement = _get_positive_int("CONSUMER_DB_STATEMENT_TIMEOUT_MS", 10000)
    if lock > statement or statement > 60000:
        raise ConfigurationError("Consumer DB timeouts must satisfy 0 < lock <= statement <= 60000")
    return lock, statement

def get_alert_scan_interval_seconds() -> int:
    return _get_positive_int("ALERT_SCAN_INTERVAL_SECONDS", 60)


def get_speed_expiry_minutes() -> int:
    return _get_positive_int("ANOMALOUS_SPEED_EXPIRY_MINUTES", 10)


def get_lag_interval_seconds() -> int:
    return _get_positive_int("LAG_COLLECTION_INTERVAL_SECONDS", 60)


def get_cdc_interval_seconds() -> int:
    return _get_positive_int("CDC_COLLECTION_INTERVAL_SECONDS", 60)


def get_threshold_interval_seconds() -> int:
    return _get_positive_int("TECHNICAL_THRESHOLD_INTERVAL_SECONDS", 60)


def get_technical_thresholds():
    from delivery_shared.technical_thresholds import Thresholds
    return Thresholds(
        lag_limit=_get_positive_int("TECHNICAL_LAG_LIMIT", 1000),
        lag_seconds=_get_positive_int("TECHNICAL_LAG_DURATION_SECONDS", 300),
        cdc_down_seconds=_get_positive_int("TECHNICAL_CDC_DOWN_SECONDS", 120),
        wal_limit_bytes=_get_positive_int("TECHNICAL_WAL_LIMIT_BYTES", 1_000_000_000),
        lag_interval=get_lag_interval_seconds(),
        cdc_interval=get_cdc_interval_seconds(),
    )


def get_consumer_metrics_interval_seconds() -> int:
    return _get_positive_int("CONSUMER_METRICS_INTERVAL_SECONDS", 30)
