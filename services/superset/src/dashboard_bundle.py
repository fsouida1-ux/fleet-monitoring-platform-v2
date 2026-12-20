"""Native Superset ZIP export/import for the qualified fleet assets only.

The archive is validated before saving or importing. No database password
is persisted; the receiving instance supplies its own BI password.
"""
import argparse
from collections import Counter
from io import BytesIO
import json
import os
from pathlib import Path, PurePosixPath
import sys
from zipfile import ZipFile

from dashboard_contract import CHARTS, DASHBOARDS
from dataset_contract import DATABASE_NAME, DATASETS, SCHEMA
from provision_dashboards import asset_uuid, unique
from provision_datasets import Api, BASE_URL, ContractError, check_database, require

MASK = "XXXXXXXXXX"
MAX_BYTES = 5_000_000


def secret_values():
    return tuple(value for key, value in os.environ.items()
                 if (key.endswith("_PASSWORD") or key == "SUPERSET_SECRET_KEY")
                 and len(value) >= 6)


def read_bundle(blob, secrets=()):
    """Check the ZIP envelope and known secrets before parsing any YAML."""
    require(0 < len(blob) <= MAX_BYTES, "Invalid bundle size")
    with ZipFile(BytesIO(blob)) as archive:
        files = [entry for entry in archive.infolist() if not entry.is_dir()]
        require(len(files) == 17 and sum(e.file_size for e in files) <= MAX_BYTES,
                "Unexpected bundle contents or size")
        entries, roots = {}, set()
        for entry in files:
            path = PurePosixPath(entry.filename)
            require(not path.is_absolute() and ".." not in path.parts
                    and "\\" not in entry.filename and len(path.parts) >= 2
                    and path.suffix == ".yaml", "Unsafe or unexpected bundle path")
            roots.add(path.parts[0])
            relative = "/".join(path.parts[1:])
            require(relative not in entries, "Duplicate archive path")
            content = archive.read(entry).decode("utf-8")
            require(not any(secret in content for secret in secrets if secret),
                    "Secret detected in bundle")
            entries[relative] = content
        require(len(roots) == 1 and "metadata.yaml" in entries, "Invalid bundle root")

    kinds = Counter(key.split("/")[0] for key in entries)
    require(kinds == {"metadata.yaml": 1, "databases": 1, "datasets": 5,
                      "charts": 8, "dashboards": 2}, "Unexpected asset counts")
    return entries


def validate_bundle(blob, secrets=()):
    """Validate native YAML identity, dependency and connection configuration."""
    import yaml
    from sqlalchemy.engine import make_url

    entries = {key: yaml.safe_load(value) for key, value in read_bundle(blob, secrets).items()}
    require(all(isinstance(doc, dict) for doc in entries.values()), "Invalid YAML asset")
    database_path = next(key for key in entries if key.startswith("databases/"))
    database = entries[database_path]
    url = make_url(database["sqlalchemy_uri"])
    require(database["database_name"] == DATABASE_NAME and url.drivername == "clickhousedb"
            and url.username == "fleet_bi" and url.host == "clickhouse"
            and url.port == 8123 and url.database == SCHEMA and not url.query
            and url.password == MASK, "Unexpected or unmasked database connection")
    for key in ("encrypted_extra", "masked_encrypted_extra", "ssh_tunnel", "password"):
        require(database.get(key) in (None, "", {}, "{}", MASK), "Unexpected credential field")
    # No arbitrary engine connection parameters; only the default empty settings.
    extra = database.get("extra") or {}
    if isinstance(extra, str):
        extra = json.loads(extra)
    require(isinstance(extra, dict), "Invalid database extra")
    for key in ("engine_params", "metadata_params"):
        require(extra.get(key) in (None, "", {}, "{}", []), "Unexpected engine parameters")
    datasets = [v for k, v in entries.items() if k.startswith("datasets/")]
    require({d["table_name"] for d in datasets} == {d.name for d in DATASETS}
            and all(d["schema"] == SCHEMA and not d.get("sql")
                    and str(d["database_uuid"]) == str(database["uuid"]) for d in datasets),
            "Unexpected dataset connection")
    dataset_uuids = {d["table_name"]: str(d["uuid"]) for d in datasets}
    expected_charts = {asset_uuid("chart/" + c.key): c for c in CHARTS}
    charts = [v for k, v in entries.items() if k.startswith("charts/")]
    require({str(c["uuid"]) for c in charts} == set(expected_charts), "Unexpected chart UUIDs")
    for chart in charts:
        spec = expected_charts[str(chart["uuid"])]
        require(chart["slice_name"] == spec.title and chart["viz_type"] == spec.viz
                and str(chart["dataset_uuid"]) == dataset_uuids[spec.dataset],
                "Invalid chart dependency")
    dashboards = [v for k, v in entries.items() if k.startswith("dashboards/")]
    require({(d["slug"], str(d["uuid"])) for d in dashboards}
            == {(d.slug, asset_uuid("dashboard/" + d.slug)) for d in DASHBOARDS},
            "Unexpected dashboard identities")
    return database_path


def export_bundle(api):
    ids = []
    for spec in DASHBOARDS:
        match = unique(api.items("/dashboard/"), "slug", spec.slug)
        require(match is not None, "Dashboard missing")
        ids.append(match["id"])
    response = api.session.get(BASE_URL + "/api/v1/dashboard/export/",
                               params={"q": json.dumps(ids)}, timeout=90)
    require(response.ok, f"Dashboard export HTTP {response.status_code}")
    validate_bundle(response.content, secret_values())
    return response.content


def import_bundle(api, blob, password):
    path = validate_bundle(blob, secret_values())
    require(bool(password), "BI password required")
    # Native import only against empty managed namespace, not an overwrite/update.
    for endpoint, field, names in (
        ("/database/", "database_name", {DATABASE_NAME}),
        ("/dataset/", "table_name", {d.name for d in DATASETS}),
        ("/chart/", "slice_name", {c.title for c in CHARTS}),
        ("/dashboard/", "slug", {d.slug for d in DASHBOARDS}),
    ):
        require(not any(item.get(field) in names for item in api.items(endpoint)),
                "Managed assets already exist; import requires fresh metadata")
    api.call("POST", "/dashboard/import/",
             files={"formData": ("fleet-dashboards.zip", blob, "application/zip")},
             data={"overwrite": "false", "passwords": json.dumps({path: password})})


def verify_restored(api):
    """Verify imported assets without re-provisioning datasets/charts."""
    db = unique(api.items("/database/"), "database_name", DATABASE_NAME)
    require(db is not None, "Restored database missing")
    check_database(api, db["id"])
    dsids = {}
    for spec in DATASETS:
        ds = unique(api.items("/dataset/"), "table_name", spec.name)
        require(ds is not None and ds["schema"] == SCHEMA
                and ds["database"]["id"] == db["id"], "Restored dataset mismatch")
        detail = api.call("GET", f"/dataset/{ds['id']}")["result"]
        metrics = {m["metric_name"]: m["expression"] for m in detail["metrics"]}
        require(not detail.get("sql") and set(spec.required_columns)
                <= {c["column_name"] for c in detail["columns"]}
                and all(metrics.get(m.name) == m.expression for m in spec.metrics),
                "Restored columns or metrics mismatch")
        dsids[spec.name] = ds["id"]
    charts = {}
    for spec in CHARTS:
        item = unique(api.items("/chart/"), "slice_name", spec.title)
        require(item is not None, "Restored chart missing")
        cid = item["id"]
        detail = api.call("GET", f"/chart/{cid}")["result"]
        dsid = dsids[spec.dataset]
        require(detail["uuid"] == asset_uuid("chart/" + spec.key)
                and detail["viz_type"] == spec.viz and detail["datasource_id"] == dsid,
                "Restored chart identity or dataset mismatch")
        form = json.loads(detail["params"])
        expected = spec.form_data(dsid)
        require(all(form.get(k) == v for k, v in expected.items() if k != "datasource")
                and form.get("datasource") in (None, expected["datasource"]),
                "Restored chart form mismatch: " + spec.key)
        # The native ZIP may omit the derived query context. Regenerate it from
        # the verified form/contract using restored dataset IDs, not source IDs.
        api.call("PUT", f"/chart/{cid}", json={
            "query_context": json.dumps(spec.query_context(dsid))})
        charts[spec.key] = cid
    for spec in DASHBOARDS:
        item = unique(api.items("/dashboard/"), "slug", spec.slug)
        require(item is not None, "Restored dashboard missing")
        did = item["id"]
        detail = api.call("GET", f"/dashboard/{did}")["result"]
        require(detail["uuid"] == asset_uuid("dashboard/" + spec.slug)
                and detail["dashboard_title"] == spec.title, "Restored dashboard mismatch")
        layout = json.loads(detail["position_json"])
        row_ids = layout["GRID_ID"]["children"]
        require(len(row_ids) == len(spec.rows), "Restored row count mismatch")
        for rid, expected_row in zip(row_ids, spec.rows):
            actual = [layout[key]["meta"] for key in layout[rid]["children"]]
            require([(m["chartId"], m["width"], m["height"]) for m in actual]
                    == [(charts[k], w, h) for k, w, h in expected_row],
                    "Restored chart placement mismatch")
        linked = api.call("GET", f"/dashboard/{did}/charts")["result"]
        require({c["id"] for c in linked} == {charts[k] for k in spec.keys},
                "Restored chart links mismatch")
        if not detail["published"]:
            # Publication status is not guaranteed by native export. Explicitly publish.
            api.call("PUT", f"/dashboard/{did}", json={"published": True})
        require(api.call("GET", f"/dashboard/{did}")["result"]["published"],
                "Restored dashboard not published")
    print("PASS: restored 1 database, 5 datasets, 14 metrics, 8 charts, 2 dashboards", flush=True)
    return charts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("export", "import"))
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    api = Api(os.environ["SUPERSET_ADMIN_USERNAME"], os.environ["SUPERSET_ADMIN_PASSWORD"])
    try:
        if args.mode == "export":
            args.path.write_bytes(export_bundle(api))
            print("PASS: native ZIP exported; known secrets absent", flush=True)
        else:
            import_bundle(api, args.path.read_bytes(), os.environ["CLICKHOUSE_BI_PASSWORD"])
            verify_restored(api)
    finally:
        api.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("BI bundle failed: " + type(exc).__name__ +
              (": " + str(exc) if isinstance(exc, ContractError) else ""), file=sys.stderr)
        raise SystemExit(1)
