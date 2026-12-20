"""Provision dashboard metadata through Superset REST; never delete assets."""
import json
import os
import sys
from uuid import uuid5, NAMESPACE_URL

from dashboard_contract import CHARTS, DASHBOARDS, layout
from provision_datasets import Api, ContractError, provision, require


def unique(items, field, value):
    matches = [item for item in items if item.get(field) == value]
    require(len(matches) <= 1, f"Duplicate dashboard asset: {value}")
    return matches[0] if matches else None


def asset_uuid(key):
    return str(uuid5(NAMESPACE_URL, "fleet-monitoring-v2/bi/" + key))


def ensure_chart(api, chart, dsid, dashboard_id):
    uid = asset_uuid("chart/" + chart.key)
    existing = unique(api.items("/chart/"), "slice_name", chart.title)
    form = chart.form_data(dsid)
    context = chart.query_context(dsid)
    if existing:
        cid = existing["id"]
        detail = api.call("GET", f"/chart/{cid}")["result"]
        # Do not overwrite a user's unrelated same-name chart or edited configuration.
        require(detail.get("uuid") == uid and detail.get("viz_type") == chart.viz
                and detail.get("datasource_id") == dsid
                and json.loads(detail.get("params") or "{}") == form
                and json.loads(detail.get("query_context") or "{}") == context,
                f"Conflicting chart configuration: {chart.title}")
        attached = {item["id"] if isinstance(item, dict) else item
                    for item in detail.get("dashboards", [])}
        if dashboard_id not in attached:
            api.call("PUT", f"/chart/{cid}", json={"dashboards": sorted(attached | {dashboard_id})})
    else:
        cid = api.call("POST", "/chart/", json={
            "slice_name": chart.title, "uuid": uid, "viz_type": chart.viz,
            "datasource_id": dsid, "datasource_type": "table",
            "params": json.dumps(form), "query_context": json.dumps(context),
            "description": chart.description, "cache_timeout": -1,
            "dashboards": [dashboard_id],
        })["id"]
    return cid, uid, chart.title


def provision_dashboards(api, dataset_ids, *, chart_specs=CHARTS, dashboard_specs=DASHBOARDS):
    charts, dashboards = {}, {}
    by_key = {chart.key: chart for chart in chart_specs}
    for dash in dashboard_specs:
        existing = unique(api.items("/dashboard/"), "slug", dash.slug)
        uid = asset_uuid("dashboard/" + dash.slug)
        if existing:
            did = existing["id"]
            detail = api.call("GET", f"/dashboard/{did}")["result"]
            require(detail.get("uuid") == uid and detail.get("dashboard_title") == dash.title,
                    f"Conflicting dashboard: {dash.slug}")
        else:
            did = api.call("POST", "/dashboard/", json={
                "dashboard_title": dash.title, "slug": dash.slug,
                "uuid": uid, "published": False,
            })["id"]
        dashboards[dash.slug] = did
        for key in dash.keys:
            chart = by_key[key]
            charts[key] = ensure_chart(api, chart, dataset_ids[chart.dataset], did)
        expected_layout = layout(dash, charts)
        detail = api.call("GET", f"/dashboard/{did}")["result"]
        old = json.loads(detail.get("position_json") or "{}")
        require(not old or old == expected_layout,
                f"Existing dashboard layout differs: {dash.slug}")
        if not old or not detail.get("published"):
            api.call("PUT", f"/dashboard/{did}", json={
                "position_json": json.dumps(expected_layout), "published": True,
                "json_metadata": json.dumps({"native_filter_configuration": [],
                                              "refresh_frequency": 0,
                                              "color_scheme": "supersetColors"}),
            })
        print(f"PASS: dashboard {dash.title}: {len(dash.keys)} charts", flush=True)
    return dashboards, charts


def main():
    api = Api(os.environ["SUPERSET_ADMIN_USERNAME"], os.environ["SUPERSET_ADMIN_PASSWORD"])
    try:
        _, ids = provision(api, os.environ["CLICKHOUSE_BI_PASSWORD"])
        provision_dashboards(api, ids)
        print("S6b.02 BUSINESS DASHBOARDS PROVISIONED", flush=True)
    finally:
        api.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("Dashboard provisioning failed: " + type(exc).__name__ +
              (": " + str(exc) if isinstance(exc, ContractError) else ""), file=sys.stderr)
        raise SystemExit(1)
