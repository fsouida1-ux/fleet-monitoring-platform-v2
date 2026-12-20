"""Test the demo-only visual upgrade without live Superset or data."""
from copy import deepcopy
import json
from pathlib import Path
import sys

import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "services/superset/src"))
from dashboard_contract import CHARTS, layout
from demo_dashboard_contract import DEMO_CHARTS, DEMO_DASHBOARDS
from demo_presentation import COLORS, STYLED_CHARTS, STYLED_DASHBOARDS, install_presentation
from provision_dashboards import asset_uuid
from provision_datasets import ContractError

DS = {c.dataset: i for i, c in enumerate(DEMO_CHARTS, 100)}


class MemoryApi:
    def __init__(self, empty=False):
        self.charts, self.dashboards, self.writes = {}, {}, []
        if not empty:
            ids = {}
            for i, c in enumerate(DEMO_CHARTS, 1):
                uid = asset_uuid("chart/" + c.key)
                did = next(j for j, d in enumerate(DEMO_DASHBOARDS, 1000) if c.key in d.keys)
                self.charts[i] = {
                    "id": i, "uuid": uid, "slice_name": c.title,
                    "datasource_id": DS[c.dataset], "viz_type": c.viz,
                    "params": json.dumps(c.form_data(DS[c.dataset])),
                    "query_context": json.dumps(c.query_context(DS[c.dataset])),
                    "dashboards": [did],
                }
                ids[c.key] = (i, uid, c.title)
            for i, d in enumerate(DEMO_DASHBOARDS, 1000):
                self.dashboards[i] = {
                    "id": i, "slug": d.slug, "dashboard_title": d.title,
                    "uuid": asset_uuid("dashboard/" + d.slug), "published": True,
                    "position_json": json.dumps(layout(d, ids)),
                    "json_metadata": json.dumps({"refresh_frequency": 30}),
                }

    def items(self, endpoint):
        return deepcopy(list((self.charts if endpoint == "/chart/" else self.dashboards).values()))

    def call(self, method, path, **kwargs):
        parts = path.strip("/").split("/")
        store = self.charts if parts[0] == "chart" else self.dashboards
        if method == "POST":
            i = len(store) + (1 if store is self.charts else 1000)
            store[i] = {"id": i, **deepcopy(kwargs["json"])}
            self.writes.append((method, path))
            return {"id": i}
        i = int(parts[1])
        if len(parts) == 3:
            assert parts[2] == "charts"
            return {"result": [{"id": k} for k, c in self.charts.items() if i in c["dashboards"]]}
        if method == "PUT":
            store[i].update(deepcopy(kwargs["json"]))
            self.writes.append((method, path))
        return {"result": deepcopy(store[i])}


def test_presentation_preserves_queries_and_chart_count():
    assert len(CHARTS) == 8 and len(STYLED_CHARTS) == 11
    for before, after in zip(DEMO_CHARTS, STYLED_CHARTS):
        assert before.key == after.key
        old, new = before.query_context(5), after.query_context(5)
        old_form, new_form = old.pop("form_data"), new.pop("form_data")
        assert old == new
        if before.key.startswith("demo-daily-"):
            assert new_form == {**old_form, "x_axis_title": "", "y_axis_title": "",
                                "x_axis_time_format": "%d %b"}
        else:
            assert old_form == new_form
    assert sorted(k for d in STYLED_DASHBOARDS for k in d.keys) == sorted(c.key for c in STYLED_CHARTS)
    assert all(sum(w for _, w, _ in row) == 12 for d in STYLED_DASHBOARDS for row in d.rows)


def check_install_and_repeat(empty):
    api = MemoryApi(empty)
    ids, charts = install_presentation(api, DS)
    assert len(ids) == 2 and len(charts) == 11
    assert len(api.charts) == 11 and len(api.dashboards) == 2
    assert len(set(x[0] for x in charts.values())) == 11
    for d in STYLED_DASHBOARDS:
        metadata = json.loads(api.dashboards[ids[d.slug]]["json_metadata"])
        assert metadata["label_colors"] == COLORS[d.slug]
        assert metadata["refresh_frequency"] == (0 if empty else 30)
    writes = len(api.writes)
    assert (ids, charts) == install_presentation(api, DS)
    assert len(api.writes) == writes


def test_install_existing():
    check_install_and_repeat(False)


def test_install_fresh():
    check_install_and_repeat(True)


def test_partial_rename_recovers_without_duplicate():
    api = MemoryApi()
    api.charts[1]["slice_name"] = STYLED_CHARTS[0].title
    install_presentation(api, DS)
    assert len(api.charts) == 11


def test_upgrade_previously_styled_demo():
    api = MemoryApi()
    _, charts = install_presentation(api, DS)
    for c in DEMO_CHARTS:
        if c.key.startswith("demo-daily-"):
            detail = api.charts[charts[c.key][0]]
            detail["params"] = json.dumps(c.form_data(DS[c.dataset]))
            detail["query_context"] = json.dumps(c.query_context(DS[c.dataset]))
    api.writes.clear()
    install_presentation(api, DS)
    assert len(api.writes) == 2
    assert all(path.startswith("/chart/") for _, path in api.writes)


def test_conflicting_chart_refused_before_presentation_writes():
    api = MemoryApi()
    api.charts[1]["slice_name"] = STYLED_CHARTS[0].title
    api.charts[11]["uuid"] = "unrelated"
    with unittest.TestCase().assertRaises(ContractError):
        install_presentation(api, DS)
    assert not api.writes


def test_manual_layout_change_refused():
    api = MemoryApi()
    api.charts[1]["slice_name"] = STYLED_CHARTS[0].title
    old = json.loads(api.dashboards[1000]["position_json"])
    old["CHART-fleet-volume"]["meta"]["width"] = 5
    api.dashboards[1000]["position_json"] = json.dumps(old)
    with unittest.TestCase().assertRaisesRegex(ContractError, "layout"):
        install_presentation(api, DS)
    assert not api.writes


# Also executable without pytest in restricted environments.
if __name__ == "__main__":
    suite = unittest.TestSuite(unittest.FunctionTestCase(test) for test in (
        test_presentation_preserves_queries_and_chart_count, test_install_existing,
        test_install_fresh, test_partial_rename_recovers_without_duplicate, test_upgrade_previously_styled_demo,
        test_conflicting_chart_refused_before_presentation_writes, test_manual_layout_change_refused))
    raise SystemExit(not unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful())
