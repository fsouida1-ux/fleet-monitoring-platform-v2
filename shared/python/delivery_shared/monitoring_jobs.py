"""Read-only Kafka monitoring and reusable operational alert scans."""
from datetime import datetime, timezone
import logging

from .alerts import scan_driver_alerts, scan_delivery_alerts
from .pipeline_metrics import emit_metric

LOG = logging.getLogger(__name__)
OPS_GROUP = "delivery-processing-group"
ANALYTICS_GROUP = "delivery-analytics-group"
SOURCE_TOPICS = ("orders-events", "gps-events")


def scan_alerts(cur, inactive_minutes, expiry_minutes):
    at = datetime.now(timezone.utc)
    scan_driver_alerts(cur, at, inactive_minutes, expiry_minutes)
    scan_delivery_alerts(cur, at)


def partition_lag(start, end, committed):
    """Lag is an offset distance, not a guarantee of record count or freshness."""
    if (type(start) is not int or type(end) is not int or start < 0 or end < start):
        return None, "UNAVAILABLE"
    if committed is None or committed == -1:
        return end-start, "UNCOMMITTED_EARLIEST"
    if type(committed) is not int or committed < 0 or committed > end:
        return None, "UNAVAILABLE"
    if committed < start:
        return end-start, "OFFSET_EXPIRED"
    return end-committed, "OK"


def sample_lag(admin, partition_factory, group=OPS_GROUP, topics=SOURCE_TOPICS):
    """KafkaAdminClient 3.0.13; discover partitions and read offsets only."""
    metadata = admin.describe_topics(list(topics))
    partitions = []
    found = set()
    for topic in metadata:
        name = topic.get("name", topic.get("topic"))
        if name not in topics or topic.get("error_code", 0) != 0:
            continue
        items = topic.get("partitions", [])
        if not items:
            raise RuntimeError("topic has no partitions")
        for row in items:
            if row.get("error_code", 0) != 0:
                raise RuntimeError("partition unavailable")
            number = row.get("partition_index", row.get("partition"))
            if type(number) is not int or number < 0:
                raise RuntimeError("invalid partition metadata")
            partitions.append(partition_factory(name, number))
        found.add(name)
    if found != set(topics) or len(set(partitions)) != len(partitions):
        raise RuntimeError("incomplete topic metadata")
    partitions.sort(key=lambda p: (p.topic,p.partition))
    committed = admin.list_group_offsets({group: partitions})[group]
    # Raw wire sentinels documented by ListOffsets: -2 earliest, -1 latest.
    beginnings = admin.list_partition_offsets(dict.fromkeys(partitions,-2))
    ends = admin.list_partition_offsets(dict.fromkeys(partitions,-1))
    rows = []
    for tp in partitions:
        start = getattr(beginnings.get(tp),"offset",None)
        end = getattr(ends.get(tp),"offset",None)
        offset = getattr(committed.get(tp),"offset",None)
        value, status = partition_lag(start,end,offset)
        rows.append((value, {"consumer_group":group,"topic":tp.topic,
                             "partition":tp.partition,"beginning_offset":start,
                             "end_offset":end,"committed_offset":offset,"status":status}))
    return rows


def record_lag(cur, rows, group=OPS_GROUP):
    at = datetime.now(timezone.utc)
    for value,tags in rows:
        emit_metric(cur,"consumer_lag_partition",value,tags,
                    "INFO" if tags["status"]=="OK" else "WARNING",at)
    complete = bool(rows) and all(value is not None for value,_ in rows)
    tags = {"consumer_group":group,"status":"OK" if complete else "UNAVAILABLE",
            "partitions":len(rows),
            "uncommitted_partitions":sum(t["status"]=="UNCOMMITTED_EARLIEST" for _,t in rows),
            "expired_partitions":sum(t["status"]=="OFFSET_EXPIRED" for _,t in rows)}
    emit_metric(cur,"consumer_lag",sum(value for value,_ in rows) if complete else None,
                tags,"WARNING" if not complete or tags["expired_partitions"] else "INFO",at)


def collect_lag(cur, bootstrap, group=OPS_GROUP):
    # Delayed import keeps pure business-rule tests independent of broker/client.
    from kafka import KafkaAdminClient, TopicPartition
    admin = None
    try:
        admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=10000,
                                 client_id="fleet-scheduled-jobs")
        rows = sample_lag(admin,TopicPartition,group)
    except Exception as exc:
        LOG.warning("Kafka lag unavailable error_type=%s",type(exc).__name__)
        rows = []
    finally:
        if admin is not None:
            try:
                admin.close()
            except Exception as exc:
                LOG.warning("Kafka admin close failed error_type=%s",type(exc).__name__)
    record_lag(cur,rows,group)


def collect_cdc_unavailable(cur):
    """Sprint 3 has no CDC profile. Do not invent measurements or incidents."""
    tags = {"status":"UNAVAILABLE","reason":"CDC_PROFILE_NOT_DEPLOYED"}
    for name in ("cdc_connector_running","cdc_lag_bytes","cdc_wal_retained_bytes"):
        emit_metric(cur,name,None,tags,"INFO")
