"""Build and validate private staging tables before atomic publication.

Single writer per mart; the scheduler holds a PostgreSQL advisory lock.
Each table is published atomically, not a transaction across both marts.
No business KPI or GPS quality calculation is implemented here.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class Mart:
    name: str
    columns: tuple
    select_sql: str
    key: str
    invalid: str

    @property
    def published(self):
        return f"marts.{self.name}"

    @property
    def staging(self):
        return f"marts_staging.{self.name}"


DELIVERIES = Mart(
    "fact_deliveries",
    ("order_id", "event_id", "event_seq", "schema_version", "legacy_order",
     "selection_basis", "status", "customer_id", "merchant_id", "zone_id", "driver_id",
     "amount", "currency", "created_at", "promised_at", "assigned_at", "delivered_at",
     "cancellation_reason", "event_time", "received_at"),
    """SELECT order_id,event_id,event_seq,schema_version,legacy_order,
        multiIf(isNull(event_seq),'EVENT_TIME_FALLBACK',seq_count>1,'SEQUENCE_CONFLICT','SEQUENCE'),status,
        customer_id,merchant_id,zone_id,driver_id,amount,currency,created_at,
        promised_at,assigned_at,delivered_at,cancellation_reason,event_time,received_at
        FROM (
            SELECT *, count() OVER (PARTITION BY order_id,event_seq) AS seq_count,
                row_number() OVER (
                PARTITION BY order_id
                ORDER BY isNotNull(event_seq) DESC, event_seq DESC NULLS LAST,
                         event_time DESC, event_id DESC, ingest_version DESC
            ) AS rn
            FROM raw.order_events FINAL
        ) WHERE rn=1""",
    "order_id",
    """order_id=0 OR event_id='' OR schema_version NOT IN (1,2)
       OR (isNull(event_seq) AND (NOT legacy_order OR selection_basis!='EVENT_TIME_FALLBACK'))
       OR (isNotNull(event_seq) AND (event_seq=0 OR selection_basis!='SEQUENCE'))
       OR (status IS NOT NULL AND status NOT IN
           ('CREATED','ASSIGNED','PICKED_UP','IN_TRANSIT','DELIVERED','CANCELLED'))
       OR (NOT legacy_order AND isNull(status))
       OR (amount IS NOT NULL AND amount<0)
       OR (currency IS NOT NULL AND currency!='MAD')""",
)
ALERTS = Mart(
    "fact_alerts",
    ("alert_id", "alert_type", "driver_id", "order_id", "started_at",
     "resolved_at", "duration_seconds", "status", "last_change_id", "reason"),
    """SELECT alert_id,last.1,last.2,last.3,started_at,resolved_at,
        dateDiff('millisecond',started_at,resolved_at)/1000.0,last.4,last.5,last.6
        FROM (
            SELECT alert_id,
                argMax(tuple(alert_type,driver_id,order_id,status,change_id,reason),
                       tuple(changed_at,change_id)) AS last,
                min(if(status='ACTIVE',toNullable(changed_at),NULL)) AS started_at,
                max(if(status='RESOLVED',toNullable(changed_at),NULL)) AS resolved_at
            FROM raw.alert_events FINAL GROUP BY alert_id
        )""",
    "alert_id",
    """isNull(started_at) OR alert_type='' OR status NOT IN ('ACTIVE','RESOLVED')
       OR (status='ACTIVE' AND isNotNull(resolved_at))
       OR (status='RESOLVED' AND (isNull(resolved_at) OR resolved_at<started_at))
       OR (isNotNull(duration_seconds) AND duration_seconds<0)""",
)
MARTS = (DELIVERIES, ALERTS)


class MartValidationError(RuntimeError):
    """The published table has not been exchanged."""


def rebuild_mart(client, spec):
    """Clear only staging, build with one query, validate then swap names."""
    if spec not in MARTS:
        raise ValueError("Unknown mart")
    client.command(f"TRUNCATE TABLE {spec.staging} SYNC")
    client.command(f"INSERT INTO {spec.staging} ({', '.join(spec.columns)}) "
                   + spec.select_sql, settings={"async_insert": 0})
    count, distinct, invalid = client.query(
        f"SELECT count(),uniqExact({spec.key}),countIf({spec.invalid}) FROM {spec.staging}"
    ).result_rows[0]
    if count != distinct or invalid:
        raise MartValidationError(f"{spec.name}: rows={count}, distinct={distinct}, invalid={invalid}")
    # EXCHANGE across two Atomic databases. On success the previous complete
    # generation remains under the staging name until the next rebuild.
    # Do not retry EXCHANGE alone on an ambiguous acknowledgement.
    client.command(f"EXCHANGE TABLES {spec.published} AND {spec.staging}")
    return count
