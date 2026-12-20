"""Fleet dashboards: exclusively the qualified physical marts datasets."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Chart:
    key: str
    title: str
    dataset: str
    viz: str
    metrics: tuple
    columns: tuple = ()
    fmt: str = ",d"
    description: str = ""

    def form_data(self, dataset_id):
        data = {
            "datasource": f"{dataset_id}__table", "viz_type": self.viz,
            "adhoc_filters": [], "time_range": "No filter",
            "row_limit": 1000,
        }
        if self.viz == "big_number_total":
            data.update(metric=self.metrics[0], y_axis_format=self.fmt,
                        subheader=self.description, header_font_size=0.4,
                        subheader_font_size=0.15)
        elif self.viz == "table":
            data.update(query_mode="aggregate", groupby=list(self.columns),
                        metrics=list(self.metrics), all_columns=[], order_by_cols=[],
                        include_search=bool(self.columns), show_cell_bars=False,
                        table_timestamp_format="smart_date", page_length=15)
        else:
            data.update(x_axis=self.columns[0], groupby=[], metrics=list(self.metrics),
                        x_axis_sort=self.columns[0], x_axis_sort_asc=True, show_legend=False,
                        show_value=True, y_axis_format=self.fmt, orientation="horizontal",
                        color_scheme="supersetColors", truncate_metric=False,
                        x_axis_title="", y_axis_title="Count", rich_tooltip=True,
                        x_axis_time_format="smart_date")
        return data

    def query_context(self, dataset_id):
        return {
            "datasource": {"id": dataset_id, "type": "table"},
            "force": True, "result_format": "json", "result_type": "full",
            "form_data": self.form_data(dataset_id),
            "queries": [{
                "columns": list(self.columns), "metrics": list(self.metrics),
                "filters": [], "extras": {"having": "", "where": ""},
                "orderby": [[self.columns[0], True]] if self.columns else [], "row_limit": 1000,
                "time_range": "No filter", "is_timeseries": False,
                "post_processing": [],
            }],
        }


CHARTS = (
    Chart("volume", "Fleet | Order volume", "v_delivery_kpi", "table",
          ("orders", "delivered"), description="Global orders and delivered orders"),
    Chart("ontime", "Fleet | On-time delivery rate", "v_delivery_kpi", "big_number_total",
          ("on_time_rate",), fmt=".1%", description="Eligible deliveries"),
    Chart("delay", "Fleet | Average delivery time (min)", "v_delivery_kpi", "big_number_total",
          ("avg_delivery_minutes",), fmt=",.1f", description="Minutes"),
    Chart("gross", "Fleet | Gross ordered amount (MAD)", "v_delivery_kpi", "big_number_total",
          ("gross_amount_mad",), fmt=",.2f", description="MAD"),
    Chart("zones", "Fleet | Delivery performance by zone", "v_delivery_analytics", "table",
          ("orders", "delivered", "late_deliveries", "avg_delivery_minutes"), ("zone_name",),
          description="Orders, delivered, late and average minutes per zone"),
    Chart("drivers", "Fleet | Recent emitting drivers", "v_gps_kpi", "big_number_total",
          ("recent_emitting_drivers",), description="Rolling 5 min; excludes GPS jumps"),
    Chart("flags", "Fleet | GPS quality flags", "v_gps_quality_kpi", "echarts_timeseries_bar",
          ("flagged_events",), ("dq_flag_value",), description="Flags may overlap"),
    Chart("alerts", "Fleet | Alert episodes by type", "v_alert_kpi", "echarts_timeseries_bar",
          ("alert_episodes",), ("alert_type",), description="Episodes, not transitions"),
)


@dataclass(frozen=True)
class Dashboard:
    slug: str
    title: str
    rows: tuple

    @property
    def keys(self):
        return tuple(key for row in self.rows for key, _, _ in row)


DASHBOARDS = (
    Dashboard("fleet-delivery-performance", "Delivery Performance",
              ((("volume", 6, 28), ("ontime", 3, 28), ("delay", 3, 28)),
               (("gross", 4, 28), ("zones", 8, 28)))),
    Dashboard("fleet-data-quality", "Fleet & Data Quality",
              ((("drivers", 4, 28), ("flags", 8, 28)), (("alerts", 12, 28),))),
)


def layout(dashboard, charts):
    """Build v2 dashboard layout with stable keys and actual chart IDs/UUIDs."""
    result = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": dashboard.title}},
    }
    for index, row in enumerate(dashboard.rows):
        row_id = f"ROW-fleet-{index}"
        children = [f"CHART-fleet-{key}" for key, _, _ in row]
        result["GRID_ID"]["children"].append(row_id)
        result[row_id] = {"id": row_id, "type": "ROW", "children": children,
                          "parents": ["ROOT_ID", "GRID_ID"],
                          "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for key, width, height in row:
            chart_id, chart_uuid, title = charts[key]
            node_id = f"CHART-fleet-{key}"
            result[node_id] = {"id": node_id, "type": "CHART", "children": [],
                               "parents": ["ROOT_ID", "GRID_ID", row_id],
                               "meta": {"chartId": chart_id, "uuid": chart_uuid,
                                        "sliceName": title, "width": width, "height": height}}
    return result

