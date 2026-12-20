"""Provision and check the demo dashboards without loading fixture marts."""
import json
import os
from demo_dashboard_contract import DEMO_CHARTS, DEMO_DASHBOARDS
from dashboard_contract import layout
from provision_dashboards import provision_dashboards
from provision_datasets import Api, provision, require


def chart_rows(api, cid):
    result = api.call("GET", f"/chart/{cid}/data/", params={"force": "true"})["result"]
    require(len(result) == 1 and not result[0].get("error"), "Chart query error")
    return result[0]["data"]


def main():
    require(os.environ.get("POSTGRES_DB") == "fleet_demo_s702", "Demo database required")
    api = Api(os.environ["SUPERSET_ADMIN_USERNAME"], os.environ["SUPERSET_ADMIN_PASSWORD"])
    try:
        _, ids = provision(api, os.environ["CLICKHOUSE_BI_PASSWORD"])
        def install():
            return provision_dashboards(api, ids, chart_specs=DEMO_CHARTS,
                                        dashboard_specs=DEMO_DASHBOARDS)
        dashboards, charts = install()
        require((dashboards, charts) == install(), "Asset IDs changed")
        require(len(charts) == 11 and len(dashboards) == 2, "Incorrect demo asset count")
        for dash in DEMO_DASHBOARDS:
            did = dashboards[dash.slug]
            detail = api.call("GET", f"/dashboard/{did}")["result"]
            require(detail["published"] and json.loads(detail["position_json"]) == layout(dash, charts),
                    "Dashboard configuration differs")
            actual = api.call("GET", f"/dashboard/{did}/charts")["result"]
            require({x["id"] for x in actual} == {charts[k][0] for k in dash.keys},
                    "Dashboard chart membership mismatch")
        rows = {key: chart_rows(api, item[0]) for key, item in charts.items()}
        n = rows["volume"][0]["orders"]
        delivered = rows["volume"][0]["delivered"]
        for key in ("demo-daily-volume", "demo-driver-performance", "zones"):
            require(sum(r["orders"] for r in rows[key]) == n
                    and sum(r["delivered"] for r in rows[key]) == delivered,
                    "Breakdown does not reconcile: " + key)
        late = sum(r["late_deliveries"] for r in rows["demo-daily-late"])
        require(late == sum(r["late_deliveries"] for r in rows["zones"]) > 0, "Late breakdown mismatch")
        require(n >= 100 and delivered > 0 and len(rows["demo-daily-volume"]) >= 7,
                "Historical activity missing")
        require(float(rows["gross"][0]["gross_amount_mad"]) > 0 and
                rows["ontime"][0]["on_time_rate"] is not None and
                rows["delay"][0]["avg_delivery_minutes"] is not None,
                "Business KPIs missing")
        print(f"[PASS] 11 chart queries, stable IDs, 2 published dashboards; orders={n}, delivered={delivered}, late={late}")
        print("S7.02 DEMO DASHBOARD API PASSED", flush=True)
    finally:
        api.close()


if __name__ == "__main__":
    main()
