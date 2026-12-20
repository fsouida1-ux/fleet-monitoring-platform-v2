from io import BytesIO
from pathlib import Path
import sys
from zipfile import ZipFile

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "services/superset/src"))
from dashboard_bundle import read_bundle, import_bundle
from provision_datasets import ContractError


def entries():
    result = {"metadata.yaml": "version: 1.0.0", "databases/fleet.yaml": "{}"}
    for group, count in (("datasets", 5), ("charts", 8), ("dashboards", 2)):
        for index in range(count):
            result[f"{group}/{index}.yaml"] = "{}"
    return result


def archive(values):
    stream = BytesIO()
    with ZipFile(stream, "w") as bundle:
        for key, value in values.items():
            bundle.writestr("export/" + key, value)
    return stream.getvalue()


def test_envelope_accepts_exact_expected_file_counts():
    values = entries()
    assert read_bundle(archive(values)) == values


def test_secret_rejected_before_yaml_parse():
    values = entries()
    values["databases/fleet.yaml"] = "password: secret-123"
    with pytest.raises(ContractError, match="Secret detected"):
        read_bundle(archive(values), ("secret-123",))


def test_traversal_rejected():
    values = entries()
    values["../fleet.yaml"] = values.pop("databases/fleet.yaml")
    with pytest.raises(ContractError, match="Unsafe"):
        read_bundle(archive(values))


def test_unexpected_assets_rejected():
    values = entries()
    values["charts/9.yaml"] = "{}"
    with pytest.raises(ContractError, match="Unexpected"):
        read_bundle(archive(values))


def test_collision_refuses_import(monkeypatch):
    import dashboard_bundle
    monkeypatch.setattr(dashboard_bundle, "validate_bundle", lambda *_: "databases/fleet.yaml")

    class Api:
        def items(self, path):
            assert path == "/database/"
            return [{"database_name": "Fleet ClickHouse"}]

        def call(self, *args, **kwargs):
            pytest.fail("Import must not be called with existing assets")

    with pytest.raises(ContractError, match="already exist"):
        import_bundle(Api(), b"bundle", "test-password")
