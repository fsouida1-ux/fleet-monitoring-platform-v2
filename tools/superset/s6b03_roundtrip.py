"""Round-trip acceptance on two disposable Compose projects."""
import os
from pathlib import Path
import sys

sys.path.insert(0, "/opt/fleet-bi")
from dashboard_bundle import export_bundle, import_bundle, verify_restored
from provision_dashboards import provision_dashboards
from provision_datasets import Api, ContractError, provision, require
from s6b01_acceptance import client, denied, seed
from s6b02_acceptance import decimal, rows

BUNDLE = Path("/bundle/fleet-dashboards.zip")


def source(api):
    _, ids = provision(api, os.environ["CLICKHOUSE_BI_PASSWORD"])
    provision_dashboards(api, ids)
    BUNDLE.write_bytes(export_bundle(api))
    print("PASS: native dashboard ZIP, exact 17 YAML files, no known secrets", flush=True)


def restore(api):
    require(not api.items("/dashboard/") and not api.items("/chart/")
            and not api.items("/dataset/"), "Target metadata is not empty")
    print("PASS: fresh target metadata before import", flush=True)
    blob = BUNDLE.read_bytes()
    import_bundle(api, blob, os.environ["CLICKHOUSE_BI_PASSWORD"])
    charts = verify_restored(api)
    require(len(api.items("/dashboard/")) == 2 and len(api.items("/chart/")) == 8
            and len(api.items("/dataset/")) == 5, "Unexpected imported asset counts")
    try:
        import_bundle(api, blob, os.environ["CLICKHOUSE_BI_PASSWORD"])
    except ContractError as exc:
        require("already exist" in str(exc), "Unexpected repeat-import failure")
    else:
        raise ContractError("Repeat import should be refused")
    print("PASS: repeat import refused without overwrite", flush=True)
    sync, bi = client("sync"), client("bi")
    try:
        denied(bi, "SELECT count() FROM raw.order_events", "raw read")
        denied(bi, "SELECT count() FROM marts_staging.fact_deliveries", "staging read")
        denied(bi, "INSERT INTO marts.fact_deliveries SELECT * FROM marts.fact_deliveries WHERE 0", "mart write")
        def data(key):
            return rows(api, charts[key])
        require(data("ontime")[0]["on_time_rate"] is None
                and data("gross")[0]["gross_amount_mad"] is None, "Empty KPI NULL changed")
        seed(sync)
        v = data("volume")[0]
        require(v["orders"] == 3 and v["delivered"] == 2, "Volume mismatch")
        require(decimal(data("ontime")[0]["on_time_rate"], "0.5"), "Rate mismatch")
        require(decimal(data("delay")[0]["avg_delivery_minutes"], "60"), "Duration mismatch")
        require(decimal(data("gross")[0]["gross_amount_mad"], "140.40"), "Gross mismatch")
        zones = {r["zone_name"]: r for r in data("zones")}
        require(set(zones) == {"Centre", "Nord"}, "Zones mismatch")
        for name, orders, late, minutes in (("Centre", 1, 0, "30"), ("Nord", 2, 1, "90")):
            r = zones[name]
            require(r["orders"] == orders and r["delivered"] == 1
                    and r["late_deliveries"] == late
                    and decimal(r["avg_delivery_minutes"], minutes), "Zone metrics mismatch")
        require(data("drivers")[0]["recent_emitting_drivers"] == 2, "Driver KPI mismatch")
        require({r["dq_flag_value"]: r["flagged_events"] for r in data("flags")}
                == {"GPS_JUMP": 1, "ANOMALOUS_SPEED": 1, "LATE_EVENT": 1}, "Flag mismatch")
        require({r["alert_type"]: r["alert_episodes"] for r in data("alerts")}
                == {"DRIVER_INACTIVE": 1, "ANOMALOUS_SPEED": 1}, "Alert mismatch")
        print("PASS: all 8 restored chart queries match fixture and NULL semantics", flush=True)
    finally:
        sync.close()
        bi.close()


def main():
    mode = sys.argv[1]
    require(mode in ("source", "restore") and os.environ.get("S6B03_ISOLATED") == "1"
            and os.environ.get("POSTGRES_DB") == "fleet_s6b03_" + mode, "Disposable stack required")
    api = Api(os.environ["SUPERSET_ADMIN_USERNAME"], os.environ["SUPERSET_ADMIN_PASSWORD"])
    try:
        (source if mode == "source" else restore)(api)
    finally:
        api.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("Round trip failed: " + type(exc).__name__ +
              (": " + str(exc) if isinstance(exc, ContractError) else ""), file=sys.stderr)
        raise SystemExit(1)
