"""Read-only logical quality checks; persist counts, never customer payloads."""
import logging

from .pipeline_metrics import emit_metric
from .publish_marts import DELIVERIES, ALERTS

LOG = logging.getLogger(__name__)

CHECKS = {
    "orders_raw_duplicate_ids": "SELECT count()-uniqExact(event_id) FROM raw.order_events FINAL",
    "orders_raw_sequence_conflicts": """SELECT count() FROM (
        SELECT order_id,event_seq FROM raw.order_events FINAL
        WHERE schema_version=2 AND NOT legacy_order
        GROUP BY order_id,event_seq HAVING count()>1)""",
    "orders_raw_invalid_v2": """SELECT countIf(order_id=0 OR event_id='' OR isNull(event_seq)
        OR event_seq=0 OR isNull(status) OR status NOT IN
            ('CREATED','ASSIGNED','PICKED_UP','IN_TRANSIT','DELIVERED','CANCELLED')
        OR isNull(amount) OR amount<0 OR isNull(currency) OR currency!='MAD'
        OR isNull(customer_id) OR customer_id=0 OR isNull(merchant_id) OR merchant_id=0
        OR isNull(zone_id) OR zone_id=0 OR isNull(created_at) OR isNull(promised_at))
        FROM raw.order_events FINAL WHERE schema_version=2 AND NOT legacy_order""",
    "gps_raw_duplicate_ids": "SELECT count()-uniqExact(event_id) FROM raw.gps_events FINAL",
    "delivery_duplicate_orders": "SELECT count()-uniqExact(order_id) FROM marts.v_delivery_analytics",
    "alert_duplicate_episodes": "SELECT count()-uniqExact(alert_id) FROM marts.v_alert_analytics",
    "gps_duplicate_events": "SELECT count()-uniqExact(event_id) FROM marts.v_gps_analytics",
    "delivery_invalid": f"""SELECT countIf({DELIVERIES.invalid}
        OR (NOT legacy_order AND (schema_version!=2 OR isNull(customer_id)
            OR customer_id=0 OR isNull(merchant_id) OR merchant_id=0
            OR isNull(zone_id) OR zone_id=0 OR isNull(amount) OR isNull(currency)
            OR isNull(created_at) OR isNull(promised_at)
            OR promised_at<created_at
            OR (status='DELIVERED' AND (isNull(delivered_at) OR delivered_at<created_at))
            OR (status IN ('ASSIGNED','PICKED_UP','IN_TRANSIT','DELIVERED')
                AND (isNull(driver_id) OR driver_id=0 OR isNull(assigned_at))))))
        FROM marts.fact_deliveries""",
    "alert_invalid": f"SELECT countIf({ALERTS.invalid} OR last_change_id=0) FROM marts.fact_alerts",
    "gps_invalid": """SELECT countIf(event_id='' OR driver_id=0 OR source_ingest_version=0
        OR NOT isFinite(latitude) OR latitude NOT BETWEEN -90 AND 90
        OR NOT isFinite(longitude) OR longitude NOT BETWEEN -180 AND 180
        OR NOT isFinite(speed_kmh) OR speed_kmh NOT BETWEEN 0 AND 250
        OR (isNotNull(gps_accuracy_m) AND (NOT isFinite(gps_accuracy_m) OR gps_accuracy_m<0))
        OR arrayUniq(dq_flag)!=length(dq_flag)
        OR arrayExists(x -> x NOT IN ('GPS_JUMP','LATE_EVENT','UNKNOWN_DRIVER','ANOMALOUS_SPEED'), dq_flag))
        FROM marts.v_gps_analytics""",
    "delivery_invalid_references": """SELECT countIf(
        (driver_dim_id=0 AND driver_name!='UNKNOWN_DRIVER')
        OR (driver_dim_id!=0 AND ifNull(driver_id,0)!=driver_dim_id)
        OR (merchant_dim_id=0 AND merchant_name!='UNKNOWN_MERCHANT')
        OR (merchant_dim_id!=0 AND ifNull(merchant_id,0)!=merchant_dim_id)
        OR (zone_dim_id=0 AND zone_name!='UNKNOWN_ZONE')
        OR (zone_dim_id!=0 AND ifNull(zone_id,0)!=zone_dim_id))
        FROM marts.v_delivery_analytics""",
    "gps_invalid_references": """SELECT countIf((driver_dim_id=0 AND driver_name!='UNKNOWN_DRIVER')
        OR (driver_dim_id!=0 AND driver_id!=driver_dim_id)) FROM marts.v_gps_analytics""",
    "alert_invalid_references": """SELECT countIf((driver_dim_id=0 AND driver_name!='UNKNOWN_DRIVER')
        OR (driver_dim_id!=0 AND ifNull(driver_id,0)!=driver_dim_id)) FROM marts.v_alert_analytics""",
    "date_duplicate_keys": "SELECT count()-uniqExact(date) FROM marts.dim_date",
}
COVERAGE = {
    "legacy_deliveries": "SELECT countIf(legacy_order) FROM marts.fact_deliveries",
    "delivery_unknown_driver": "SELECT countIf(driver_dim_id=0) FROM marts.v_delivery_analytics",
    "delivery_unknown_merchant": "SELECT countIf(merchant_dim_id=0) FROM marts.v_delivery_analytics",
    "delivery_unknown_zone": "SELECT countIf(zone_dim_id=0) FROM marts.v_delivery_analytics",
    "gps_unknown_driver": "SELECT countIf(driver_dim_id=0) FROM marts.v_gps_analytics",
    "gps_jump": "SELECT countIf(has(dq_flag,'GPS_JUMP')) FROM marts.v_gps_analytics",
    "gps_late": "SELECT countIf(has(dq_flag,'LATE_EVENT')) FROM marts.v_gps_analytics",
    "gps_anomalous_speed": "SELECT countIf(has(dq_flag,'ANOMALOUS_SPEED')) FROM marts.v_gps_analytics",
}


def _in_scope(name, scope):
    if scope not in (None, "delivery", "alert", "gps", "date"):
        raise ValueError("Unknown quality scope")
    return (scope is None or name.startswith(scope + "_")
            or (scope == "delivery" and (name.startswith("orders_raw_") or name == "legacy_deliveries")))


def check_quality(cur, client, now, *, scope=None):
    """Counts over published facts/views; legitimate unknowns/flags are coverage."""
    errors = {}
    for name, sql in CHECKS.items():
        if not _in_scope(name, scope):
            continue
        count = int(client.query(sql).result_rows[0][0])
        errors[name] = count
        emit_metric(cur, "analytics_dq_violations", count, {"check": name},
                    "ALERT" if count else "INFO", now)
        if count:
            LOG.error("analytics quality check=%s violations=%s", name, count)
    for name, sql in COVERAGE.items():
        if not _in_scope(name, scope):
            continue
        count = int(client.query(sql).result_rows[0][0])
        emit_metric(cur, "analytics_dq_coverage", count, {"check": name}, measured_at=now)
    return errors
