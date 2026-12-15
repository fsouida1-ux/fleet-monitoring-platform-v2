import pytest
from psycopg2.extensions import parse_dsn

from delivery_shared import config


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    """Isole les tests de la configuration locale."""
    variables = (
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_DB",
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "KAFKA_BOOTSTRAP_SERVERS",
        "GPS_SPEED_THRESHOLD_KMH",
        "DRIVER_INACTIVE_MINUTES",
        "DELIVERY_DELAY_MINUTES",
        "METRICS_INTERVAL_SECONDS",
        "OUTBOX_POLL_INTERVAL_SECONDS",
    )

    for name in variables:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def postgres_env(monkeypatch):
    """Configuration PostgreSQL valide et fictive."""
    monkeypatch.setenv("POSTGRES_USER", "admin")
    monkeypatch.setenv("POSTGRES_PASSWORD", "test-password")
    monkeypatch.setenv("POSTGRES_DB", "delivery")


def test_postgres_dsn_defaults(postgres_env):
    dsn = config.get_postgres_dsn()

    assert dsn == (
        "postgresql://admin:test-password"
        "@localhost:5432/delivery"
    )


def test_postgres_dsn_custom_host_and_port(
    postgres_env, monkeypatch
):
    monkeypatch.setenv("POSTGRES_HOST", "postgres")
    monkeypatch.setenv("POSTGRES_PORT", "5433")

    parsed = parse_dsn(config.get_postgres_dsn())

    assert parsed["host"] == "postgres"
    assert parsed["port"] == "5433"


def test_postgres_dsn_special_characters(
    postgres_env, monkeypatch
):
    user = "user@fleet"
    password = "pass@word:/?#% 2026"
    database = "delivery/test"

    monkeypatch.setenv("POSTGRES_USER", user)
    monkeypatch.setenv("POSTGRES_PASSWORD", password)
    monkeypatch.setenv("POSTGRES_DB", database)

    parsed = parse_dsn(config.get_postgres_dsn())

    assert parsed["user"] == user
    assert parsed["password"] == password
    assert parsed["dbname"] == database


def test_postgres_dsn_ipv6(postgres_env, monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", "::1")

    parsed = parse_dsn(config.get_postgres_dsn())

    assert parsed["host"] == "::1"


@pytest.mark.parametrize(
    "name",
    [
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
        "POSTGRES_DB",
    ],
)
def test_missing_postgres_variable(
    postgres_env, monkeypatch, name
):
    monkeypatch.delenv(name)

    with pytest.raises(config.ConfigurationError, match=name):
        config.get_postgres_dsn()


def test_empty_postgres_host(postgres_env, monkeypatch):
    monkeypatch.setenv("POSTGRES_HOST", " ")

    with pytest.raises(
        config.ConfigurationError,
        match="POSTGRES_HOST",
    ):
        config.get_postgres_dsn()


@pytest.mark.parametrize(
    "value", ["abc", "0", "-1", "65536", "70000", ""]
)
def test_invalid_postgres_port(
    postgres_env, monkeypatch, value
):
    monkeypatch.setenv("POSTGRES_PORT", value)

    with pytest.raises(
        config.ConfigurationError,
        match="POSTGRES_PORT",
    ):
        config.get_postgres_dsn()


def test_kafka_bootstrap_servers(monkeypatch):
    monkeypatch.setenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "kafka:19092",
    )

    assert config.get_kafka_bootstrap_servers() == "kafka:19092"


@pytest.mark.parametrize("value", [None, "", "   "])
def test_invalid_kafka_bootstrap_servers(monkeypatch, value):
    if value is not None:
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", value)

    with pytest.raises(
        config.ConfigurationError,
        match="KAFKA_BOOTSTRAP_SERVERS",
    ):
        config.get_kafka_bootstrap_servers()


@pytest.mark.parametrize(
    "getter, expected",
    [
        (config.get_speed_threshold_kmh, 130.0),
        (config.get_driver_inactive_minutes, 5),
        (config.get_delivery_delay_minutes, 45),
        (config.get_metrics_interval_seconds, 30),
        (config.get_outbox_poll_interval_seconds, 2),
    ],
)
def test_default_values(getter, expected):
    assert getter() == expected


@pytest.mark.parametrize(
    "name, getter, value, expected",
    [
        (
            "GPS_SPEED_THRESHOLD_KMH",
            config.get_speed_threshold_kmh,
            "135.5",
            135.5,
        ),
        (
            "DRIVER_INACTIVE_MINUTES",
            config.get_driver_inactive_minutes,
            "10",
            10,
        ),
        (
            "DELIVERY_DELAY_MINUTES",
            config.get_delivery_delay_minutes,
            "60",
            60,
        ),
        (
            "METRICS_INTERVAL_SECONDS",
            config.get_metrics_interval_seconds,
            "15",
            15,
        ),
        (
            "OUTBOX_POLL_INTERVAL_SECONDS",
            config.get_outbox_poll_interval_seconds,
            "4",
            4,
        ),
    ],
)
def test_custom_values(
    monkeypatch, name, getter, value, expected
):
    monkeypatch.setenv(name, value)

    assert getter() == expected


@pytest.mark.parametrize(
    "name, getter",
    [
        (
            "DRIVER_INACTIVE_MINUTES",
            config.get_driver_inactive_minutes,
        ),
        (
            "DELIVERY_DELAY_MINUTES",
            config.get_delivery_delay_minutes,
        ),
        (
            "METRICS_INTERVAL_SECONDS",
            config.get_metrics_interval_seconds,
        ),
        (
            "OUTBOX_POLL_INTERVAL_SECONDS",
            config.get_outbox_poll_interval_seconds,
        ),
    ],
)
@pytest.mark.parametrize(
    "value", ["0", "-5", "abc", "", "1.5"]
)
def test_invalid_integer_values(
    monkeypatch, name, getter, value
):
    monkeypatch.setenv(name, value)

    with pytest.raises(config.ConfigurationError, match=name):
        getter()


@pytest.mark.parametrize(
    "value", ["0", "-10", "abc", "", "nan", "inf", "-inf"]
)
def test_invalid_speed_threshold(monkeypatch, value):
    monkeypatch.setenv("GPS_SPEED_THRESHOLD_KMH", value)

    with pytest.raises(
        config.ConfigurationError,
        match="GPS_SPEED_THRESHOLD_KMH",
    ):
        config.get_speed_threshold_kmh()
