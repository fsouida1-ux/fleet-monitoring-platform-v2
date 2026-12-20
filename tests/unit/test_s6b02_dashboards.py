import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "services/superset/src"))
from dashboard_contract import CHARTS, DASHBOARDS, layout
from dataset_contract import DATASETS
from provision_dashboards import asset_uuid, unique
from provision_datasets import ContractError


def test_eight_charts_use_qualified_datasets_and_metrics():
    datasets = {d.name: d for d in DATASETS}
    assert len(CHARTS) == 8
    assert len({c.key for c in CHARTS}) == 8
    for chart in CHARTS:
        dataset = datasets[chart.dataset]
        assert set(chart.metrics) <= {metric.name for metric in dataset.metrics}
        assert set(chart.columns) <= set(dataset.required_columns)
        form = chart.form_data(42)
        query = chart.query_context(42)
        assert form["datasource"] == "42__table"
        assert query["datasource"] == {"id": 42, "type": "table"}
        assert query["form_data"] == form
        assert query["queries"][0]["metrics"] == list(chart.metrics)
        assert form["time_range"] == "No filter"
        assert not form["adhoc_filters"]


def test_dashboard_layout_and_widths():
    ids = {c.key: (i, asset_uuid("chart/" + c.key), c.title)
           for i, c in enumerate(CHARTS, 1)}
    assert [len(d.keys) for d in DASHBOARDS] == [5, 3]
    assert sorted(k for d in DASHBOARDS for k in d.keys) == sorted(ids)
    for dashboard in DASHBOARDS:
        result = layout(dashboard, ids)
        for row_id in result["GRID_ID"]["children"]:
            children = [result[key] for key in result[row_id]["children"]]
            assert sum(c["meta"]["width"] for c in children) == 12
            assert all(c["parents"] == ["ROOT_ID", "GRID_ID", row_id] for c in children)
        assert {v["meta"]["chartId"] for v in result.values()
                if isinstance(v, dict) and v["type"] == "CHART"} == {
                    ids[k][0] for k in dashboard.keys}


def test_duplicate_asset_is_rejected():
    assert unique([], "slug", "fleet") is None
    with pytest.raises(ContractError):
        unique([{"slug": "fleet"}, {"slug": "fleet"}], "slug", "fleet")


def test_formats_and_stable_uuid():
    formats = {chart.key: chart.fmt for chart in CHARTS}
    assert formats["ontime"] == ".1%"
    assert formats["gross"] == ",.2f"
    assert formats["delay"] == ",.1f"
    assert asset_uuid("chart/volume") == asset_uuid("chart/volume")
    assert asset_uuid("chart/volume") != asset_uuid("chart/delay")
