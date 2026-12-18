"""Disposable real-database acceptance for S4.03 synchronization."""
from datetime import timedelta
import json
import os
from uuid import uuid4

import clickhouse_connect
import psycopg2

from delivery_shared.alerts import _open, _resolve
from delivery_shared.config import get_postgres_dsn
from delivery_shared.sync_raw import ALERTS, METRICS, SyncSettings, sync_stream


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def pg():
    return psycopg2.connect(get_postgres_dsn(), connect_timeout=5)


def insert_fixture(conn, driver, at, value):
    identity = str(uuid4())
    with conn.cursor() as cur:
        require(_open(cur, "ANOMALOUS_SPEED", identity, driver, None,
                      at, at, "TEST_SPEED", {}), "Alert was not opened")
        cur.execute("SELECT change_id FROM alert_state_changes WHERE alert_id=%s", (identity,))
        change_id = cur.fetchone()[0]
        cur.execute("""INSERT INTO technical.pipeline_metrics
            (metric_name,measured_at,value,tags,severity)
            VALUES ('s403_test',%s,%s,'{"source":"acceptance"}'::jsonb,'INFO')
            RETURNING metric_id""", (at, value))
        metric_id = cur.fetchone()[0]
    return identity, change_id, metric_id


def cycle(conn, client):
    settings = SyncSettings(overlap_minutes=5, batch_max_rows=1)
    with conn.cursor() as cur:
        results = [sync_stream(cur, client, stream, settings) for stream in (ALERTS, METRICS)]
    conn.commit()
    return results


def logical_ids(client, stream, ids):
    column = stream.columns[stream.id_index]
    # IDs come directly from PostgreSQL bigint RETURNING, not external input.
    literals = ",".join(str(int(i)) for i in ids)
    return client.query(f"SELECT {column} FROM {stream.target} FINAL "
                        f"WHERE {column} IN ({literals}) ORDER BY {column}").result_rows


def main():
    require(os.environ.get("S403_ISOLATED") == "1"
            and os.environ.get("POSTGRES_DB") == "fleet_s403"
            and os.environ.get("POSTGRES_HOST") == "postgres"
            and os.environ.get("CLICKHOUSE_HOST") == "clickhouse", "Disposable stack required")
    control, low, high = pg(), pg(), pg()
    client = None
    try:
        client = clickhouse_connect.get_client(
            host="clickhouse", username="fleet_sync",
            password=os.environ["CLICKHOUSE_SYNC_PASSWORD"],
            connect_timeout=5, send_receive_timeout=15, query_retries=0)
        for stream in (ALERTS, METRICS):
            require(client.query(f"SELECT count() FROM {stream.target}").result_rows == [(0,)],
                    "Target must start empty")
        with control.cursor() as cur:
            cur.execute("SELECT clock_timestamp()")
            at = cur.fetchone()[0] - timedelta(seconds=20)
            cur.execute("INSERT INTO drivers(name) VALUES ('s403 low'),('s403 high') RETURNING driver_id")
            drivers = [r[0] for r in cur.fetchall()]
        control.commit()

        # Allocate smaller IDs first. Keep this transaction invisible.
        lo = insert_fixture(low, drivers[0], at, None)
        hi = insert_fixture(high, drivers[1], at + timedelta(seconds=2), 0)
        require(lo[1] < hi[1] and lo[2] < hi[2], "Expected sequence allocation order")
        high.commit()
        cycle(control, client)
        for stream, index in ((ALERTS, 1), (METRICS, 2)):
            require(logical_ids(client, stream, [lo[index], hi[index]]) == [(hi[index],)],
                    "First cycle should only see the committed higher ID")
        print("PASS: high IDs committed and synchronized while low IDs remain invisible", flush=True)

        low.commit()
        with control.cursor() as cur:
            require(_resolve(cur, hi[0], at + timedelta(seconds=3), "TEST_RESOLVED"),
                    "Expected rapid alert resolution")
            cur.execute("SELECT change_id FROM alert_state_changes WHERE alert_id=%s AND status='RESOLVED'",
                        (hi[0],))
            resolved_id = cur.fetchone()[0]
        control.commit()
        expected_alerts = sorted([lo[1], hi[1], resolved_id])
        expected_metrics = sorted([lo[2], hi[2]])

        # First restart-style run recovers late committed older IDs. The next
        # run rereads the same rows and must still return one logical copy.
        for iteration in range(2):
            cycle(control, client)
            require(logical_ids(client, ALERTS, expected_alerts) == [(i,) for i in expected_alerts],
                    "Lost or duplicated logical alert transition")
            require(logical_ids(client, METRICS, expected_metrics) == [(i,) for i in expected_metrics],
                    "Lost or duplicated logical metric")
            print(f"PASS: overlap cycle {iteration+1}: 3 alert transitions and 2 logical metrics", flush=True)
        rows = client.query(
            f"SELECT metric_id,value,tags FROM raw.pipeline_metrics FINAL "
            f"WHERE metric_id IN ({lo[2]},{hi[2]}) ORDER BY metric_id"
        ).result_rows
        require([(r[0], r[1], json.loads(r[2])) for r in rows] ==
                [(lo[2], None, {"source": "acceptance"}),
                 (hi[2], 0.0, {"source": "acceptance"})], "Metric NULL/zero/tags changed")
        states = client.query(
            f"SELECT change_id,status FROM raw.alert_events FINAL "
            f"WHERE change_id IN ({hi[1]},{resolved_id}) ORDER BY change_id"
        ).result_rows
        require(states == [(hi[1], "ACTIVE"), (resolved_id, "RESOLVED")],
                "Rapid open/resolve transitions lost")
        print("PASS: reverse commit order, replay, nullable metric, rapid alert episode", flush=True)
        print("S4.03 RAW SYNC ACCEPTANCE PASSED", flush=True)
    finally:
        for conn in (control, low, high):
            conn.close()
        if client is not None:
            client.close()


if __name__ == "__main__":
    main()
