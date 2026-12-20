"""Exercise persisted chart queries and dashboard layout on disposable marts."""
from decimal import Decimal
import json
import os
import sys

sys.path.insert(0, "/opt/fleet-bi")
from dashboard_contract import CHARTS, DASHBOARDS, layout
from provision_dashboards import provision_dashboards
from provision_datasets import Api, ContractError, provision, require
from s6b01_acceptance import client, seed


def rows(api, chart_id):
    response = api.call("GET", f"/chart/{chart_id}/data/", params={"force": "true"})
    result = response["result"]
    require(len(result) == 1 and not result[0].get("error"), "Chart query error")
    return result[0]["data"]


def decimal(value, expected):
    return value is not None and Decimal(str(value)) == Decimal(expected)


def main():
    require(os.environ.get("S6B02_ISOLATED") == "1"
            and os.environ.get("POSTGRES_DB") == "fleet_s6b02_bi", "Disposable stack required")
    sync = client("sync")
    api = Api(os.environ["SUPERSET_ADMIN_USERNAME"], os.environ["SUPERSET_ADMIN_PASSWORD"])
    try:
        _, ids = provision(api, os.environ["CLICKHOUSE_BI_PASSWORD"])
        dashboards, charts = provision_dashboards(api, ids)
        require((dashboards, charts) == provision_dashboards(api, ids), "Asset IDs changed")
        require(len(charts) == 8 and len(dashboards) == 2, "Wrong asset count")
        for dash in DASHBOARDS:
            did = dashboards[dash.slug]
            detail = api.call("GET", f"/dashboard/{did}")["result"]
            require(detail["published"] and json.loads(detail["position_json"]) == layout(dash, charts),
                    "Dashboard layout or publication mismatch")
            actual = api.call("GET", f"/dashboard/{did}/charts")["result"]
            require({item["id"] for item in actual} == {charts[key][0] for key in dash.keys},
                    "Dashboard chart membership mismatch")
        print("PASS: 2 published dashboards, 8 attached charts, stable IDs and layout", flush=True)

        def data(key):
            return rows(api, charts[key][0])

        require(data("ontime")[0]["on_time_rate"] is None
                and data("gross")[0]["gross_amount_mad"] is None,
                "Empty KPI NULL changed")
        print("PASS: empty KPI returns NULL, not zero", flush=True)
        seed(sync)
        volume = data("volume")[0]
        require(volume["orders"] == 3 and volume["delivered"] == 2, "Volume mismatch")
        require(decimal(data("ontime")[0]["on_time_rate"], "0.5"), "On-time mismatch")
        require(decimal(data("delay")[0]["avg_delivery_minutes"], "60"), "Delivery time mismatch")
        require(decimal(data("gross")[0]["gross_amount_mad"], "140.40"), "Gross MAD mismatch")
        zones = {row["zone_name"]: row for row in data("zones")}
        require(set(zones) == {"Centre", "Nord"}, "Zone mismatch")
        for name, orders, late, minutes in (("Centre", 1, 0, "30"), ("Nord", 2, 1, "90")):
            row = zones[name]
            require(row["orders"] == orders and row["delivered"] == 1
                    and row["late_deliveries"] == late and decimal(row["avg_delivery_minutes"], minutes),
                    "Zone KPI mismatch: " + name)
        print("PASS: delivery charts: 3 orders, 2 delivered, 50%, 60 min, MAD 140.40, two zones", flush=True)
        require(data("drivers")[0]["recent_emitting_drivers"] == 2, "Driver KPI mismatch")
        require({r["dq_flag_value"]: r["flagged_events"] for r in data("flags")}
                == {"GPS_JUMP": 1, "ANOMALOUS_SPEED": 1, "LATE_EVENT": 1}, "GPS flags mismatch")
        require({r["alert_type"]: r["alert_episodes"] for r in data("alerts")}
                == {"DRIVER_INACTIVE": 1, "ANOMALOUS_SPEED": 1}, "Alert episodes mismatch")
        print("PASS: fleet charts: 2 recent drivers, 3 GPS flags, 2 alert episodes", flush=True)
        print("S6b.02 BUSINESS DASHBOARDS API ACCEPTANCE PASSED", flush=True)
    finally:
        api.close()
        sync.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("Acceptance failed: " + type(exc).__name__ +
              (": " + str(exc) if isinstance(exc, ContractError) else ""), file=sys.stderr)
        raise SystemExit(1)
