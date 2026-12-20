"""Opt-in demo expansion; the S6b.03 versioned bundle stays unchanged."""
from dataclasses import replace
from dashboard_contract import CHARTS, DASHBOARDS, Chart


class DailyChart(Chart):
    def form_data(self, dataset_id):
        data = super().form_data(dataset_id)
        data.update(orientation="vertical", show_legend=len(self.metrics) > 1,
                    show_value=False, x_axis_title="Order creation date (UTC)")
        return data


EXTRA_CHARTS = (
    DailyChart("demo-daily-volume", "Demo | Daily orders and deliveries",
               "v_delivery_analytics", "echarts_timeseries_bar",
               ("orders", "delivered"), ("created_date",),
               description="Grouped by order creation day, not delivery day."),
    DailyChart("demo-daily-late", "Demo | Daily late deliveries",
               "v_delivery_analytics", "echarts_timeseries_bar",
               ("late_deliveries",), ("created_date",),
               description="Late deliveries grouped by order creation day."),
    Chart("demo-driver-performance", "Demo | Delivery performance by driver",
          "v_delivery_analytics", "table",
          ("orders", "delivered", "late_deliveries", "avg_delivery_minutes"),
          ("driver_name",), description="Orders without a resolved driver appear as UNKNOWN_DRIVER."),
)
DEMO_CHARTS = CHARTS + EXTRA_CHARTS
DEMO_DASHBOARDS = (
    replace(DASHBOARDS[0], rows=DASHBOARDS[0].rows +
            ((("demo-daily-volume", 6, 32), ("demo-daily-late", 6, 32)),)),
    replace(DASHBOARDS[1], rows=DASHBOARDS[1].rows +
            ((("demo-driver-performance", 12, 40),),)),
)
