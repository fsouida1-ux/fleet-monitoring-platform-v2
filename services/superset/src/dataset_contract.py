"""Stable dataset/metric definitions. SQL views remain the business source of truth."""
from dataclasses import dataclass

DATABASE_NAME = "Fleet ClickHouse"
SCHEMA = "marts"
READ_ONLY = {
    "allow_ctas": False, "allow_cvas": False, "allow_dml": False,
    "allow_file_upload": False, "allow_run_async": False, "expose_in_sqllab": True,
}


@dataclass(frozen=True)
class Metric:
    name: str
    expression: str
    label: str
    fmt: str = ",d"

    def payload(self):
        return {"metric_name": self.name, "expression": self.expression,
                "verbose_name": self.label, "d3format": self.fmt}


@dataclass(frozen=True)
class Dataset:
    name: str
    description: str
    required_columns: tuple
    metrics: tuple


def scalar(name, label, fmt=",d"):
    # The SQL view has exactly one row. MAX preserves NULL on unknown amounts/rates.
    return Metric(name, f"MAX({name})", label, fmt)


DATASETS = (
    Dataset("v_delivery_kpi", "Global delivery KPIs. One row; no time or zone filter.",
            ("orders", "delivered", "on_time_rate", "avg_delivery_minutes", "gross_amount_mad",
             "net_amount_mad", "cancelled", "eligible_deliveries"),
            (scalar("orders", "Orders"), scalar("delivered", "Delivered orders"),
             scalar("on_time_rate", "On-time delivery rate", ".1%"),
             scalar("avg_delivery_minutes", "Average delivery delay (min)", ",.1f"),
             scalar("gross_amount_mad", "Gross ordered amount (MAD)", ",.2f"),
             scalar("net_amount_mad", "Net ordered amount (MAD)", ",.2f"),
             scalar("cancelled", "Cancelled orders"))),
    Dataset("v_delivery_analytics", "One row per order; zone/driver analysis uses logical fact flags.",
            ("order_id", "zone_dim_id", "zone_name", "driver_id", "driver_name",
             "is_delivered", "is_late", "delivery_minutes", "created_date"),
            (Metric("orders", "COUNT(*)", "Orders"),
             Metric("delivered", "SUM(is_delivered)", "Delivered orders"),
             Metric("late_deliveries", "SUM(is_late)", "Late deliveries"),
             Metric("avg_delivery_minutes", "avgOrNull(delivery_minutes)", "Average delivery delay (min)", ",.1f"))),
    Dataset("v_gps_kpi", "Global recent emitting drivers; rolling five minutes, excludes GPS_JUMP.",
            ("recent_emitting_drivers",),
            (scalar("recent_emitting_drivers", "Recent emitting drivers (5 min)"),)),
    Dataset("v_gps_quality_kpi", "One row per GPS flag; flags may overlap.",
            ("dq_flag_value", "flagged_events"),
            (Metric("flagged_events", "SUM(flagged_events)", "Flagged events"),)),
    Dataset("v_alert_kpi", "One row per alert type and status; count episodes rather than transitions.",
            ("alert_type", "status", "alert_episodes"),
            (Metric("alert_episodes", "SUM(alert_episodes)", "Alert episodes"),)),
)
