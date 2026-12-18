"""Run with the Superset image, not the fleet Python environment."""
from importlib.metadata import version
import os
import sys

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import URL


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def denied(engine, statement, label):
    try:
        with engine.connect() as connection:
            connection.execute(text(statement))
    except Exception as exc:
        message = str(exc).lower()
        check("497" in message or "access_denied" in message
              or "not enough privileges" in message or "not granted" in message,
              f"{label}: unexpected failure (not an authorization denial)")
        print(f"PASS: {label} denied", flush=True)
        return
    raise RuntimeError(f"{label}: unexpected permission")


def main():
    check(os.environ.get("S404_ISOLATED") == "1"
          and os.environ.get("POSTGRES_DB") == "fleet_s404_qualification",
          "Disposable stack required")
    for package, expected in (
        ("apache-superset", "6.1.0"),
        ("clickhouse-connect", "1.14.0"),
        ("psycopg2-binary", "2.9.13"),
    ):
        actual = version(package)
        print(f"{package}={actual}", flush=True)
        check(actual == expected, f"Version mismatch for {package}")
    print(f"SQLAlchemy={version('sqlalchemy')}; Python={sys.version.split()[0]}", flush=True)

    from superset.app import create_app
    app = create_app()
    with app.app_context():
        from superset.db_engine_specs.clickhouse import ClickHouseConnectEngineSpec

        check(ClickHouseConnectEngineSpec.engine == "clickhousedb", "Unexpected Superset engine spec")
        from superset import db
        with db.engine.connect() as connection:
            name = connection.execute(text("SELECT current_database()")).scalar()
            check(name == "superset_meta", "Wrong metadata database")
            check("alembic_version" in inspect(connection).get_table_names(),
                  "Missing metadata migrations")
    response = app.test_client().get("/health")
    check(response.status_code == 200, "Superset health failed")
    check(not app.config["FEATURE_FLAGS"].get("GLOBAL_ASYNC_QUERIES", False),
          "Unexpected async queries configuration")
    print("PASS: PostgreSQL metadata, Superset init and health without Redis/Celery", flush=True)

    engine = create_engine(URL.create(
        "clickhousedb", username="fleet_bi", password=os.environ["CLICKHOUSE_BI_PASSWORD"],
        host="clickhouse", port=8123, database="marts",
    ))
    try:
        with engine.connect() as connection:
            server, database, account = connection.execute(
                text("SELECT version(), currentDatabase(), currentUser()")
            ).fetchone()
            check(database == "marts" and account == "fleet_bi", "Wrong BI identity")
            print(f"CLICKHOUSE_SERVER={server}; dialect={engine.dialect.name}", flush=True)
            rows = connection.execute(text("SELECT count() FROM marts.fact_deliveries")).scalar()
            check(rows == 0, "Expected empty disposable mart")
            check("fact_deliveries" in inspect(connection).get_table_names(),
                  "SQLAlchemy mart reflection failed")
        print("PASS: SQLAlchemy BI connection, read and reflection on marts", flush=True)

        denied(engine, "SELECT count() FROM raw.order_events", "raw read")
        denied(engine, "SELECT count() FROM marts_staging.fact_deliveries", "staging read")
        # Empty INSERT SELECT is harmless even if the grant is accidentally broad.
        denied(engine, "INSERT INTO marts.fact_deliveries SELECT * FROM marts.fact_deliveries WHERE 0",
               "mart write")
    finally:
        engine.dispose()
    print("S4.04 SUPERSET CAPABILITY PASSED", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Never print SQLAlchemy URLs, passwords or generated credentials.
        print(f"Qualification failed: {type(exc).__name__}: "
              + (str(exc) if type(exc) is RuntimeError else "see failing stage"), file=sys.stderr)
        raise SystemExit(1)
