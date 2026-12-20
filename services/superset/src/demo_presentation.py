"""Versioned visual presentation of the isolated S7.02 demo.

The S6b base contract and native eight-chart export stay compatible.
Only managed chart names, presentation controls, layout and colors are updated.
"""
from dataclasses import asdict, replace
import json

from dashboard_contract import layout
from demo_dashboard_contract import DailyChart, DEMO_CHARTS, DEMO_DASHBOARDS
from provision_dashboards import asset_uuid, provision_dashboards, unique
from provision_datasets import require

TITLES = {
    "volume": "Orders & Deliveries",
    "ontime": "On-Time Rate",
    "delay": "Avg. Delivery Time",
    "gross": "Order Value (MAD)",
    "zones": "Deliveries by Zone",
    "drivers": "Active Drivers (5 min)",
    "flags": "GPS Quality Issues",
    "alerts": "Operational Alerts",
    "demo-daily-volume": "Daily Orders & Deliveries",
    "demo-daily-late": "Daily Late Deliveries",
    "demo-driver-performance": "Deliveries by Driver",
}
class CleanDailyChart(DailyChart):
    """Use compact dates and avoid redundant axis titles in small cards."""
    def form_data(self, dataset_id):
        data = super().form_data(dataset_id)
        data.update(x_axis_title="", y_axis_title="", x_axis_time_format="%d %b")
        return data


def styled_chart(chart):
    if isinstance(chart, DailyChart):
        fields = asdict(chart)
        fields["title"] = TITLES[chart.key]
        return CleanDailyChart(**fields)
    return replace(chart, title=TITLES[chart.key])


STYLED_CHARTS = tuple(styled_chart(c) for c in DEMO_CHARTS)
STYLED_DASHBOARDS = (
    replace(DEMO_DASHBOARDS[0], rows=(
        (("volume", 4, 25), ("ontime", 4, 25), ("delay", 4, 25)),
        (("gross", 4, 35), ("demo-daily-volume", 8, 35)),
        (("demo-daily-late", 4, 38), ("zones", 8, 38)),
    )),
    replace(DEMO_DASHBOARDS[1], rows=(
        (("drivers", 4, 28), ("alerts", 8, 28)),
        (("flags", 12, 30),),
        (("demo-driver-performance", 12, 42),),
    )),
)
BLUE, GREEN, AMBER, RED = "#2563EB", "#059669", "#D97706", "#DC2626"
COLORS = {
    STYLED_DASHBOARDS[0].slug: {
        "Orders": BLUE, "orders": BLUE,
        "Delivered orders": GREEN, "delivered": GREEN,
        "Late deliveries": AMBER, "late_deliveries": AMBER,
    },
    STYLED_DASHBOARDS[1].slug: {
        "Flagged events": AMBER, "flagged_events": AMBER,
        "Alert episodes": RED, "alert_episodes": RED,
        "LATE_EVENT": AMBER, "GPS_JUMP": RED, "ANOMALOUS_SPEED": RED,
        "DRIVER_INACTIVE": AMBER,
    },
}


def install_presentation(api, dataset_ids):
    """Upgrade known legacy assets in place, or provision them on a fresh demo.

    Preflight all existing charts/layouts before changes. The old/new states
    are accepted independently so a partial REST update is safely repeatable.
    Unknown manual modifications or unrelated same-name assets are rejected.
    Calls must be serialized.
    """
    items = api.items("/chart/")
    if not any(item.get("slice_name") in TITLES.values() for item in items):
        provision_dashboards(api, dataset_ids, chart_specs=DEMO_CHARTS,
                             dashboard_specs=DEMO_DASHBOARDS)
        items = api.items("/chart/")

    charts, legacy, chart_updates = {}, {}, []
    for old, new in zip(DEMO_CHARTS, STYLED_CHARTS):
        matches = [i for i in items if i.get("slice_name") in (old.title, new.title)]
        require(len(matches) == 1, f"Missing or conflicting managed chart: {old.key}")
        cid = matches[0]["id"]
        detail = api.call("GET", f"/chart/{cid}")["result"]
        uid = asset_uuid("chart/" + old.key)
        dsid = dataset_ids[old.dataset]
        form = json.loads(detail.get("params") or "{}")
        context = json.loads(detail.get("query_context") or "{}")
        expected_form = new.form_data(dsid)
        expected_context = new.query_context(dsid)
        require(detail.get("uuid") == uid and detail.get("datasource_id") == dsid
                and detail.get("viz_type") == old.viz
                and detail.get("slice_name") in (old.title, new.title)
                and (form, context) in ((old.form_data(dsid), old.query_context(dsid)),
                                        (expected_form, expected_context)),
                f"Unexpected chart configuration: {old.key}")
        legacy[old.key] = (cid, uid, old.title)
        charts[new.key] = (cid, uid, new.title)
        if detail["slice_name"] != new.title or (form, context) != (expected_form, expected_context):
            chart_updates.append((cid, {
                "slice_name": new.title, "params": json.dumps(expected_form),
                "query_context": json.dumps(expected_context),
            }))

    dashboards, dash_updates = {}, []
    all_dashboards = api.items("/dashboard/")
    for old, new in zip(DEMO_DASHBOARDS, STYLED_DASHBOARDS):
        item = unique(all_dashboards, "slug", new.slug)
        require(item is not None, f"Missing dashboard: {new.slug}")
        did = item["id"]
        detail = api.call("GET", f"/dashboard/{did}")["result"]
        require(detail.get("uuid") == asset_uuid("dashboard/" + new.slug)
                and detail.get("dashboard_title") == new.title and detail.get("published"),
                f"Unexpected dashboard identity: {new.slug}")
        linked = api.call("GET", f"/dashboard/{did}/charts")["result"]
        require({c["id"] for c in linked} == {charts[k][0] for k in new.keys},
                f"Unexpected chart membership: {new.slug}")
        current = json.loads(detail.get("position_json") or "{}")
        expected = layout(new, charts)
        # A previous chart rename may also have updated sliceName in layout.
        # Compare placement and identity, allowing only the known title variants.
        normalized = json.loads(json.dumps(current))
        for key, (_, _, title) in legacy.items():
            node = normalized.get(f"CHART-fleet-{key}")
            if node:
                meta = node["meta"]
                require(meta.get("sliceName") in (title, TITLES[key]),
                        f"Unexpected chart label in layout: {key}")
                meta["sliceName"] = title
        normalized_new = json.loads(json.dumps(expected))
        for key, (_, _, title) in legacy.items():
            node = normalized_new.get(f"CHART-fleet-{key}")
            if node:
                node["meta"]["sliceName"] = title
        require(normalized in (layout(old, legacy), normalized_new),
                f"Unexpected dashboard layout: {new.slug}")
        metadata = json.loads(detail.get("json_metadata") or "{}")
        desired = dict(metadata)
        desired["label_colors"] = {**(metadata.get("label_colors") or {}), **COLORS[new.slug]}
        dashboards[new.slug] = did
        if current != expected or metadata != desired:
            dash_updates.append((did, expected, desired))

    for cid, payload in chart_updates:
        api.call("PUT", f"/chart/{cid}", json=payload)
    for did, expected, desired in dash_updates:
        api.call("PUT", f"/dashboard/{did}", json={
            "position_json": json.dumps(expected), "json_metadata": json.dumps(desired),
        })
    # Verify that the server persisted the managed presentation.
    for chart in STYLED_CHARTS:
        cid = charts[chart.key][0]
        detail = api.call("GET", f"/chart/{cid}")["result"]
        require(detail["slice_name"] == chart.title
                and json.loads(detail["params"]) == chart.form_data(dataset_ids[chart.dataset])
                and json.loads(detail["query_context"]) == chart.query_context(dataset_ids[chart.dataset]),
                f"Chart presentation not persisted: {chart.key}")
    for dash in STYLED_DASHBOARDS:
        detail = api.call("GET", f"/dashboard/{dashboards[dash.slug]}")["result"]
        require(json.loads(detail["position_json"]) == layout(dash, charts)
                and all(json.loads(detail["json_metadata"])["label_colors"].get(k) == v
                        for k, v in COLORS[dash.slug].items()),
                f"Dashboard presentation not persisted: {dash.slug}")
    return dashboards, charts
