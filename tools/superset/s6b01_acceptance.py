"""Real Superset API and SQL Lab, disposable ClickHouse published facts."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from importlib.metadata import version
import os
import sys
from uuid import UUID

import clickhouse_connect
import psycopg2

sys.path.insert(0, "/opt/fleet-bi")
from dataset_contract import DATASETS
from provision_datasets import Api, ContractError, provision, require


def client(role):
    return clickhouse_connect.get_client(host="clickhouse", port=8123, username=f"fleet_{role}",
        password=os.environ[f"CLICKHOUSE_{role.upper()}_PASSWORD"],
        connect_timeout=5, send_receive_timeout=30, query_retries=0)


def denied(bi, statement, label):
    try:
        bi.command(statement)
    except Exception as exc:
        message=str(exc).lower()
        require("497" in message or "access_denied" in message or "not enough privileges" in message
                or "not granted" in message, "Permission probe failed for "+label)
    else:
        raise ContractError("Unexpected BI permission: "+label)
    print("PASS: "+label+" denied",flush=True)


def seed(sync):
    now=datetime.now(timezone.utc).replace(microsecond=0)
    created=now-timedelta(hours=3)
    promised=created+timedelta(minutes=45)
    sync.insert("marts.dim_zone",[(1,"Centre",0,1),(2,"Nord",0,1)],
                column_names=["zone_id","name","is_deleted","version"])
    columns=["order_id","event_id","event_seq","schema_version","legacy_order","selection_basis",
             "status","zone_id","driver_id","amount","currency","created_at","promised_at",
             "assigned_at","delivered_at","event_time","received_at"]
    rows=[]
    for oid,status,zone,amount,delay in ((1,"DELIVERED",1,"100.25",30),
                                        (2,"DELIVERED",2,"30.10",90),
                                        (3,"CANCELLED",2,"10.05",None)):
        delivered=created+timedelta(minutes=delay) if delay is not None else None
        rows.append((oid,f"bi-{oid}",1,2,False,"SEQUENCE",status,zone,1,Decimal(amount),"MAD",
                     created,promised,created+timedelta(minutes=5),delivered,delivered or now,now))
    sync.insert("marts.fact_deliveries",rows,column_names=columns,settings={"async_insert":0})
    cols=["event_id","driver_id","event_time","latitude","longitude","speed_kmh","gps_accuracy_m",
          "dq_flag","ingest_version","source_ingest_version"]
    recent=now-timedelta(seconds=10)
    sync.insert("marts.fact_gps",[
        ("bi-gps-1",1,recent,0.,0.,30.,5.,[],1,1),
        ("bi-gps-2",2,recent,0.,0.,150.,5.,["ANOMALOUS_SPEED","LATE_EVENT"],2,2),
        ("bi-gps-3",3,recent,0.,5.,30.,5.,["GPS_JUMP"],3,3),
    ],column_names=cols,settings={"async_insert":0})
    sync.insert("marts.fact_alerts",[
        (UUID("00000000-0000-0000-0000-000000000001"),"DRIVER_INACTIVE",1,created,None,None,"ACTIVE",1),
        (UUID("00000000-0000-0000-0000-000000000002"),"ANOMALOUS_SPEED",2,created,now,10800.,"RESOLVED",2),
    ],column_names=["alert_id","alert_type","driver_id","started_at","resolved_at",
                    "duration_seconds","status","last_change_id"],settings={"async_insert":0})


def query_metrics(api,dbid,dataset,group=None):
    spec=next(d for d in DATASETS if d.name==dataset)
    selection=[f"{m.expression} AS metric_{m.name}" for m in spec.metrics]
    if group:
        selection.insert(0,group)
    query=f"SELECT {', '.join(selection)} FROM marts.{dataset}"
    if group:
        query+=" GROUP BY "+group+" ORDER BY "+group
    return api.sql(dbid,query)


def equal_decimal(value, expected):
    return value is not None and Decimal(str(value))==Decimal(expected)


def main():
    require(os.environ.get("S6B01_ISOLATED")=="1"
            and os.environ.get("POSTGRES_DB")=="fleet_s6b01_bi","Disposable stack required")
    for name,expected in (("apache-superset","6.1.0"),("clickhouse-connect","1.14.0"),
                          ("SQLAlchemy","1.4.54"),("psycopg2-binary","2.9.13")):
        require(version(name)==expected,"Version mismatch: "+name)
    print("PASS: Superset 6.1.0 / clickhouse-connect 1.14.0 / SQLAlchemy 1.4.54",flush=True)

    with psycopg2.connect(host="postgres",port=5432,dbname=os.environ["POSTGRES_DB"],
                         user=os.environ["POSTGRES_USER"],password=os.environ["POSTGRES_PASSWORD"]) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT has_table_privilege('fleet_superset','public.orders','SELECT')")
            require(cur.fetchone()==(False,),"Metadata user can read operational orders")
    conn.close()
    sync,bi=client("sync"),client("bi")
    api=Api(os.environ["SUPERSET_ADMIN_USERNAME"],os.environ["SUPERSET_ADMIN_PASSWORD"])
    try:
        denied(bi,"SELECT count() FROM raw.order_events","raw read")
        denied(bi,"SELECT count() FROM marts_staging.fact_deliveries","staging read")
        denied(bi,"INSERT INTO marts.fact_deliveries SELECT * FROM marts.fact_deliveries WHERE 0","mart write")

        dbid,ids=provision(api,os.environ["CLICKHOUSE_BI_PASSWORD"])
        empty=query_metrics(api,dbid,"v_delivery_kpi")[0]
        require(empty["metric_orders"]==0 and empty["metric_on_time_rate"] is None
                and empty["metric_gross_amount_mad"] is None,"Empty or NULL KPI changed")
        seed(sync)
        dbid2,ids2=provision(api,os.environ["CLICKHOUSE_BI_PASSWORD"])
        require((dbid,ids)==(dbid2,ids2),"Provisioning duplicated metadata")
        require(len(ids)==5,"Five datasets required")
        print("PASS: idempotent connection/datasets, stable IDs, empty KPI NULL preserved",flush=True)

        kpi=query_metrics(api,dbid,"v_delivery_kpi")[0]
        require(kpi["metric_orders"]==3 and kpi["metric_delivered"]==2
                and kpi["metric_cancelled"]==1
                and equal_decimal(kpi["metric_on_time_rate"],"0.5")
                and equal_decimal(kpi["metric_avg_delivery_minutes"],"60")
                and equal_decimal(kpi["metric_gross_amount_mad"],"140.40")
                and equal_decimal(kpi["metric_net_amount_mad"],"130.35"),"Delivery KPI mismatch")
        zones=query_metrics(api,dbid,"v_delivery_analytics","zone_name")
        require(len(zones)==2 and zones[0]["zone_name"]=="Centre" and zones[0]["metric_orders"]==1
                and zones[1]["zone_name"]=="Nord" and zones[1]["metric_orders"]==2
                and zones[1]["metric_late_deliveries"]==1,"Zone grain or late orders mismatch")
        print("PASS: SQL Lab delivery KPI: 3 orders, 2 delivered, 50% on time, 60 min, MAD 140.40 gross / 130.35 net",flush=True)

        gps=query_metrics(api,dbid,"v_gps_kpi")[0]
        require(gps["metric_recent_emitting_drivers"]==2,"Recent driver KPI mismatch")
        flags=query_metrics(api,dbid,"v_gps_quality_kpi","dq_flag_value")
        require({r["dq_flag_value"]:r["metric_flagged_events"] for r in flags}
                =={"ANOMALOUS_SPEED":1,"LATE_EVENT":1,"GPS_JUMP":1},"GPS multi-flag KPI mismatch")
        alerts=query_metrics(api,dbid,"v_alert_kpi","alert_type")
        require({r["alert_type"]:r["metric_alert_episodes"] for r in alerts}
                =={"DRIVER_INACTIVE":1,"ANOMALOUS_SPEED":1},"Alert KPI mismatch")
        print("PASS: SQL Lab GPS and alerts: 2 recent drivers, three flags, two episodes",flush=True)
        print("S6b.01 SUPERSET CONFIGURATION & DATASETS ACCEPTANCE PASSED",flush=True)
    finally:
        api.close()
        sync.close()
        bi.close()


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        print("Acceptance failed: "+type(exc).__name__+
              (": "+str(exc) if isinstance(exc,ContractError) else ""),file=sys.stderr)
        raise SystemExit(1)
