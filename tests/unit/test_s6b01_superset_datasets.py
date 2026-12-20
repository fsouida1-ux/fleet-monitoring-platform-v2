"""Pure contract tests; Superset and SQL Lab exercised by the isolated probe."""
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"services/superset/src"))
from dataset_contract import DATASETS, READ_ONLY
from provision_datasets import ContractError, merge_metrics, ensure_dataset


def test_five_views_and_scalar_metrics():
    assert len(DATASETS)==len({d.name for d in DATASETS})==5
    assert all(d.name.startswith("v_") for d in DATASETS)
    for ds in DATASETS:
        assert len(ds.metrics)==len({m.name for m in ds.metrics})
    for ds in (DATASETS[0],DATASETS[2]):
        assert all(m.expression==f"MAX({m.name})" for m in ds.metrics)
    assert READ_ONLY["expose_in_sqllab"] and not any(v for k,v in READ_ONLY.items() if k!="expose_in_sqllab")


def test_metrics_preserve_ids_and_custom_metrics():
    spec=DATASETS[2].metrics
    existing=[{"id":7,"metric_name":"count","expression":"COUNT(*)","extra":None}]
    merged,changed=merge_metrics(existing,spec)
    assert changed and merged[0]["id"]==7 and "extra" not in merged[0]
    assert merged[1]["expression"]=="MAX(recent_emitting_drivers)"
    again,changed=merge_metrics(merged,spec)
    assert not changed and again==merged


def test_conflicting_metric_is_never_overwritten():
    with pytest.raises(ContractError):
        merge_metrics([{"metric_name":"recent_emitting_drivers","expression":"COUNT(*)"}],DATASETS[2].metrics)


def test_existing_virtual_dataset_is_rejected():
    api=MagicMock()
    d=DATASETS[0]
    api.items.return_value=[{"id":3,"table_name":d.name,"schema":"marts","database":{"id":1}}]
    api.call.return_value={"result":{"sql":"SELECT 1"}}
    with pytest.raises(ContractError):
        ensure_dataset(api,1,d)
    assert all(c.args[0]=="GET" for c in api.call.call_args_list)
