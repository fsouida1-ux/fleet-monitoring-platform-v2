"""One-off REST provisioning against the local Compose Superset service.

No credential is logged. Existing database/datasets are verified, never deleted.
Run serially; a partial successful run can be repeated.
"""
import json
import os
import sys
from uuid import uuid4

from dataset_contract import DATABASE_NAME, DATASETS, READ_ONLY, SCHEMA

BASE_URL = "http://superset:8088"
METRIC_KEYS = ("id", "metric_name", "expression", "verbose_name", "d3format",
               "metric_type", "description", "extra", "warning_text",
               "certified_by", "certification_details", "uuid")


class ContractError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise ContractError(message)


class Api:
    def __init__(self, username, password):
        import requests
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.headers.update({"Referer": BASE_URL + "/"})
        access = self.call("POST","/security/login", json={
            "username":username, "password":password, "provider":"db", "refresh":False})
        self.session.headers["Authorization"] = "Bearer "+access["access_token"]
        token = self.call("GET","/security/csrf_token/")["result"]
        self.session.headers["X-CSRFToken"] = token

    def call(self, method, path, **kwargs):
        response = self.session.request(method, BASE_URL+"/api/v1"+path, timeout=90, **kwargs)
        # The server may echo connection fields or SQL on errors: do not log bodies.
        require(response.ok, f"Superset API {method} {path}: HTTP {response.status_code}")
        return response.json()

    def items(self, path):
        result = []
        page = 0
        while True:
            body = self.call("GET",path,params={"q":json.dumps({"page":page,"page_size":100})})
            batch = body["result"]
            result.extend(batch)
            if len(result) >= body["count"]:
                return result
            require(bool(batch), f"Incomplete paginated list: {path}")
            page += 1

    def sql(self, database_id, statement):
        result = self.call("POST","/sqllab/execute/", json={
            "database_id":database_id, "schema":SCHEMA, "sql":statement,
            "runAsync":False, "queryLimit":1000, "client_id":uuid4().hex[:10],
            "tab":"Fleet BI qualification"})
        require(result.get("status")=="success", "SQL Lab did not return success")
        return result["data"]

    def close(self):
        self.session.close()


def database_payload(password):
    from sqlalchemy.engine import URL
    uri = URL.create("clickhousedb",username="fleet_bi",password=password,
                     host="clickhouse",port=8123,database=SCHEMA)
    return {"database_name":DATABASE_NAME,"sqlalchemy_uri":uri.render_as_string(hide_password=False),
            "configuration_method":"sqlalchemy_form", **READ_ONLY}


def check_database(api, database_id):
    result = api.call("GET",f"/database/{database_id}")["result"]
    for flag, expected in READ_ONLY.items():
        require(result.get(flag) is expected, f"Existing database configuration differs: {flag}")
    # Validate the configured connection via actual SQL Lab, not a masked URI.
    identity = api.sql(database_id,"SELECT currentUser() AS account, currentDatabase() AS db")
    require(identity==[{"account":"fleet_bi","db":SCHEMA}],"Unexpected SQL Lab BI identity")
    return database_id


def ensure_database(api, password):
    existing=[item for item in api.items("/database/") if item["database_name"]==DATABASE_NAME]
    require(len(existing)<=1,"Multiple Fleet ClickHouse connections")
    dbid = existing[0]["id"] if existing else api.call("POST","/database/",json=database_payload(password))["id"]
    check_database(api,dbid)
    print("PASS: Fleet ClickHouse, fleet_bi, marts, synchronous read only",flush=True)
    return dbid


def merge_metrics(existing, expected):
    """Preserve existing IDs and metrics; refuse an incompatible name collision."""
    by_name = {item["metric_name"]:item for item in existing}
    require(len(by_name)==len(existing),"Duplicate existing metric names")
    merged=[{key:metric[key] for key in METRIC_KEYS if key in metric and metric[key] is not None}
            for metric in existing]
    changed=False
    for spec in expected:
        previous=by_name.get(spec.name)
        if previous is not None:
            require(previous["expression"]==spec.expression,
                    f"Conflicting metric expression: {spec.name}")
        else:
            merged.append(spec.payload())
            changed=True
    return merged,changed


def ensure_dataset(api, dbid, spec):
    matches=[item for item in api.items("/dataset/") if item["table_name"]==spec.name
             and item.get("database",{}).get("id")==dbid and item.get("schema")==SCHEMA]
    require(len(matches)<=1,f"Duplicate dataset: {spec.name}")
    if matches:
        dsid=matches[0]["id"]
    else:
        dsid=api.call("POST","/dataset/",json={"database":dbid,"schema":SCHEMA,"table_name":spec.name})["id"]
    detail=api.call("GET",f"/dataset/{dsid}")["result"]
    require(not detail.get("sql"),f"Unexpected virtual dataset: {spec.name}")
    columns={column["column_name"] for column in detail["columns"]}
    require(set(spec.required_columns)<=columns,f"Missing reflected columns: {spec.name}")
    payload,changed=merge_metrics(detail["metrics"],spec.metrics)
    if changed:
        api.call("PUT",f"/dataset/{dsid}",json={"metrics":payload, "description":spec.description})
    current=api.call("GET",f"/dataset/{dsid}")["result"]
    require(not merge_metrics(current["metrics"],spec.metrics)[1],f"Metrics not persisted: {spec.name}")
    print(f"PASS: dataset {spec.name}, metrics {len(spec.metrics)}",flush=True)
    return dsid


def provision(api, password):
    require(bool(password),"CLICKHOUSE_BI_PASSWORD is required")
    dbid=ensure_database(api,password)
    ids={spec.name:ensure_dataset(api,dbid,spec) for spec in DATASETS}
    return dbid,ids


def main():
    api=Api(os.environ["SUPERSET_ADMIN_USERNAME"],os.environ["SUPERSET_ADMIN_PASSWORD"])
    try:
        provision(api,os.environ["CLICKHOUSE_BI_PASSWORD"])
        print("S6b.01 SUPERSET DATASETS PROVISIONED",flush=True)
    finally:
        api.close()


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        print("Dataset provisioning failed: "+type(exc).__name__+
              (": "+str(exc) if isinstance(exc,ContractError) else ""),file=sys.stderr)
        raise SystemExit(1)
