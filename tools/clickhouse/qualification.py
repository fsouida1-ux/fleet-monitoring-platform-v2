"""Disposable capability qualification, not a production schema or client."""
import argparse
from datetime import datetime, timezone
from importlib.metadata import version
import os
import subprocess
import sys

SERVER = "26.8.68.13"
DRIVER = "1.14.0"
EVENT_ID = "00000401-0000-4000-8000-000000000001"
STAMP = datetime(2026, 1, 1, 12, 0, 0, 123000, tzinfo=timezone.utc)
MILLIS = int(STAMP.timestamp() * 1000)
READER = "qualification_reader"
READER_PASSWORD = "reader-only-not-a-secret"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def one(client, sql):
    result = client.query(sql).result_rows
    require(len(result) == 1 and len(result[0]) == 1, f"Unexpected result: {sql}: {result}")
    return result[0][0]


def connect(username, password, database="default"):
    import clickhouse_connect
    return clickhouse_connect.get_client(
        host=os.environ["CH_HOST"], port=8123,
        username=username, password=password, database=database,
        connect_timeout=10, send_receive_timeout=30,
    )


def verify_versions(client):
    server = one(client, "SELECT version()")
    driver = version("clickhouse-connect")
    require(server == SERVER and driver == DRIVER, f"Wrong candidate versions: {server}, {driver}")
    print(f"SERVER_VERSION={server}; CLIENT_VERSION={driver}; PYTHON={sys.version.split()[0]}", flush=True)


def expect_denied(client, sql):
    from clickhouse_connect.driver.exceptions import DatabaseError
    try:
        client.query(sql) if sql.startswith("SELECT") else client.command(sql)
    except DatabaseError as exc:
        # Reject unrelated failures: the server must report insufficient privileges.
        require("497" in str(exc) or "ACCESS_DENIED" in str(exc),
                f"Unexpected failure (not permission denial): {exc}")
        print(f"DENIED: {sql}", flush=True)
    else:
        raise RuntimeError(f"Unexpected permission: {sql}")


def verify_logical(client):
    result = client.query("""SELECT toString(event_id), toUnixTimestamp64Milli(event_time), value
        FROM raw.qualification_events FINAL""").result_rows
    require(result == [(EVENT_ID, MILLIS, "replayed")], f"Unexpected FINAL result: {result}")
    result = client.query("""SELECT toString(event_id), argMax(value, ingest_version)
        FROM raw.qualification_events GROUP BY event_id""").result_rows
    require(result == [(EVENT_ID, "replayed")], f"Unexpected argMax result: {result}")
    require(one(client, "SELECT count() FROM raw.qualification_events FINAL") == 1,
            "Logical identity count mismatch")


def check_reader():
    reader = connect(READER, READER_PASSWORD, "marts")
    try:
        require(one(reader, "SELECT value FROM marts.published") == "new", "Reader wrong published value")
        expect_denied(reader, "SELECT count() FROM raw.qualification_events")
        expect_denied(reader, "INSERT INTO marts.published VALUES (99, 'forbidden')")
        print("MARTS_READ_ONLY=PASS", flush=True)
    finally:
        reader.close()


def qualify(client):
    client.command("CREATE DATABASE raw ENGINE = Atomic")
    client.command("CREATE DATABASE marts ENGINE = Atomic")
    client.command("""CREATE TABLE raw.qualification_events (
            driver_id UInt32, event_time DateTime64(3, 'UTC'),
            event_id UUID, ingest_version UInt64, value String
        ) ENGINE = ReplacingMergeTree(ingest_version)
        PARTITION BY toYYYYMM(event_time)
        ORDER BY (driver_id, event_time, event_id)""")
    # Stop background merges so we really verify duplicate physical records.
    client.command("SYSTEM STOP MERGES raw.qualification_events")
    try:
        from uuid import UUID
        for revision, value in [(1, "original"), (2, "replayed")]:
            client.insert("raw.qualification_events",
                          [[1, STAMP, UUID(EVENT_ID), revision, value]],
                          column_names=["driver_id", "event_time", "event_id", "ingest_version", "value"],
                          settings={"async_insert": 0})
        physical = one(client, "SELECT count() FROM raw.qualification_events SETTINGS final=0")
        require(physical == 2, f"Expected two physical rows, got {physical}")
        verify_logical(client)
        print("PHYSICAL_ROWS=2; LOGICAL_ROWS=1; FINAL=PASS; ARGMAX=PASS; UTC_MS=PASS", flush=True)
    finally:
        client.command("SYSTEM START MERGES raw.qualification_events")

    for name, value in [("published", "old"), ("staging", "new")]:
        client.command(f"CREATE TABLE marts.{name} (id UInt32, value String) ENGINE=MergeTree ORDER BY id")
        client.insert(f"marts.{name}", [[1, value]], settings={"async_insert": 0})
    require(one(client, "SELECT value FROM marts.published") == "old",
            "Published state changed before exchange")
    require(one(client, "SELECT value FROM marts.staging") == "new", "Wrong staging state")
    client.command("EXCHANGE TABLES marts.published AND marts.staging")
    require(one(client, "SELECT value FROM marts.published") == "new", "Exchange new table mismatch")
    require(one(client, "SELECT value FROM marts.staging") == "old", "Exchange old table mismatch")
    print("EXCHANGE_TABLES=PASS", flush=True)

    client.command(f"CREATE USER {READER} IDENTIFIED WITH sha256_password BY '{READER_PASSWORD}'")
    client.command(f"GRANT SELECT ON marts.* TO {READER}")
    check_reader()

    print("CANDIDATE_DEPENDENCIES_BEGIN", flush=True)
    subprocess.run([sys.executable, "-m", "pip", "freeze", "--all"], check=True)
    print("CANDIDATE_DEPENDENCIES_END", flush=True)


def verify_restart(client):
    verify_logical(client)
    require(one(client, "SELECT value FROM marts.published") == "new", "Published state lost")
    require(one(client, "SELECT value FROM marts.staging") == "old", "Staging state lost")
    check_reader()
    print("PERSISTENCE_AFTER_RESTART=PASS", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("qualify", "verify-restart"))
    args = parser.parse_args()
    require(os.environ.get("S401_ISOLATED") == "1"
            and os.environ.get("CH_HOST") == "clickhouse"
            and os.environ.get("CH_USER") == "qualification",
            "Only the isolated qualification Compose project is supported")
    client = connect(os.environ["CH_USER"], os.environ["CH_PASSWORD"])
    try:
        verify_versions(client)
        if args.phase == "qualify":
            qualify(client)
        else:
            verify_restart(client)
    finally:
        client.close()


if __name__ == "__main__":
    main()
