"""Real PG/CH fixed-cutoff and data-quality checks in a disposable project."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os

import clickhouse_connect
import psycopg2

from delivery_shared.analytics_quality import check_quality
from delivery_shared.gps_marts import rebuild_all
from delivery_shared.publish_marts import DELIVERIES, rebuild_mart
from delivery_shared.reconciliation import reconcile


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def client(role):
    return clickhouse_connect.get_client(host="clickhouse", username=f"fleet_{role}",
        password=os.environ[f"CLICKHOUSE_{role.upper()}_PASSWORD"],
        connect_timeout=5, send_receive_timeout=60, query_retries=0)


COLUMNS = ("order_id","event_id","event_seq","schema_version","legacy_order","status",
           "customer_id","merchant_id","zone_id","driver_id","amount","currency",
           "created_at","promised_at","assigned_at","delivered_at","event_time","received_at","ingest_version")
DATETIMES = {"created_at","promised_at","assigned_at","delivered_at","event_time"}


def create_order(cur, stamp, amount):
    cur.execute("""INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,created_at,promised_at)
        VALUES (1,1,1,%s,'MAD',%s,%s) RETURNING order_id""",
        (amount,stamp,stamp+timedelta(hours=1)))
    return cur.fetchone()[0]


def cancel_order(cur, oid, stamp):
    cur.execute("""UPDATE orders SET status='CANCELLED',cancellation_reason='test',
        updated_at=%s WHERE order_id=%s""", (stamp,oid))


def history(cur, ids, now):
    cur.execute("""SELECT payload FROM outbox_events WHERE aggregateid=ANY(%s)
        ORDER BY aggregateid,event_seq""", ([str(i) for i in ids],))
    payloads = [row[0] for row in cur.fetchall()]
    for p in payloads:
        cur.execute("""INSERT INTO order_status_history(order_id,event_seq,event_id,event_type,schema_version,
            status,driver_id,event_time,produced_at,received_at,legacy_order)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            tuple(p[k] for k in ("order_id","event_seq","event_id","event_type","schema_version","status",
                                  "driver_id","event_time","produced_at"))+(now,p["legacy_order"]))
    return payloads


def raw_order(p, now, version):
    return tuple(datetime.fromisoformat(p[k]) if k in DATETIMES and p[k] is not None
                 else Decimal(str(p[k])) if k=="amount" else p[k]
                 for k in COLUMNS[:-2])+(now,version)


def insert_orders(ch, rows):
    ch.insert("raw.order_events",rows,column_names=list(COLUMNS),settings={"async_insert":0})


def insert_gps(ch, rows):
    ch.insert("raw.gps_events",rows,column_names=["event_id","schema_version","driver_id","event_time",
              "received_at","latitude","longitude","speed_kmh","gps_accuracy_m","ingest_version"],
              settings={"async_insert":0})


def main():
    check(os.environ.get("S6A03_ISOLATED")=="1"
          and os.environ.get("POSTGRES_DB")=="fleet_s6a03_dq"
          and os.environ.get("CLICKHOUSE_HOST")=="clickhouse","Disposable stack required")
    a,s=client("analytics"),client("sync")
    pg=psycopg2.connect(host="postgres",port=5432,dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],password=os.environ["POSTGRES_PASSWORD"])
    now=datetime.now(timezone.utc).replace(microsecond=0)
    old=now-timedelta(minutes=35)
    mature=now-timedelta(minutes=20)
    recent=now-timedelta(minutes=5)
    try:
        with pg.cursor() as cur:
            # Seeded V1 records are deliberately aged in this disposable fixture.
            cur.execute("UPDATE order_status_history SET event_time=%s WHERE legacy_order", (old,))
            one=create_order(cur,old,Decimal("100.25"))
            two=create_order(cur,old,Decimal("30.10"))
            three=create_order(cur,recent,Decimal("10.05"))
            cancel_order(cur,one,recent)
            cancel_order(cur,two,mature)
            payloads=history(cur,[one,two,three],now)
            cur.execute("""INSERT INTO driver_positions(driver_id,latitude,longitude,speed,recorded_at,
                event_id,schema_version,gps_accuracy_m,produced_at,received_at,unknown_driver)
                VALUES (1,0,0,30,%s,'gps-ok',2,5,%s,%s,false),
                       (1,0,0,30,%s,'gps-recent',2,5,%s,%s,false)""",
                (old,old,now,recent,recent,now))
            cur.execute("""INSERT INTO invalid_events(event_id,topic,raw_payload,reason)
                VALUES ('gps-jump','gps-events',%s::jsonb,'GPS_JUMP')""",
                (json.dumps({"event_time":mature.isoformat()}),))
        pg.commit()
        # Initially CH is missing only immature order and GPS records; replay is canonical.
        rows=[raw_order(p,now,i+1) for i,p in enumerate(payloads) if p["order_id"]!=three]
        insert_orders(a,rows+[(*rows[0][:-1],100)])
        insert_gps(a,[("gps-ok",2,1,old,now,0.,0.,30.,5.,1),
                      ("gps-ok",2,1,old,now,0.,0.,30.,5.,2),
                      ("gps-jump",2,1,mature,now,0.,5.,30.,5.,3)])
        rebuild_mart(s,DELIVERIES)
        rebuild_all(s,now)
        with pg.cursor() as cur:
            result=reconcile(cur,s,now)
            check(result["watermark"].cutoff==now-timedelta(minutes=15),str(result))
            check(result["orders_status"]==result["gps_status"]=="MATCH",str(result))
            o=result["orders"]
            check(o["pg_count"]==o["ch_count"]==2 and o["pg_gross"]==Decimal("130.35")
                  and o["ch_net"]==o["pg_net"]==Decimal("100.25"),str(o))
            check(o["pg_legacy_count"]>0 and o["ch_legacy_count"]==0,str(o))
            check(o["pg_immature_events"]==2 and o["ch_immature_events"]==1,str(o))
            check(result["gps"]["pg_count"]==result["gps"]["ch_count"]==2
                  and result["gps"]["pg_immature_events"]==1,str(result))
            check(not any(check_quality(cur,s,now).values()),"Unexpected quality violation")
        pg.commit()
        print("[PASS] Fixed cutoff despite later cancellation; exact MAD; legacy separate; replay, GPS_JUMP and immature events.",flush=True)
        # A truly mature unmatched identity is detected, not mislabelled as lag.
        with pg.cursor() as cur:
            missing=create_order(cur,old,Decimal("4.99"))
            history(cur,[missing],now)
            cur.execute("""INSERT INTO driver_positions(driver_id,latitude,longitude,speed,recorded_at,
                event_id,schema_version,gps_accuracy_m,produced_at,received_at,unknown_driver)
                VALUES (1,0,0,30,%s,'gps-missing',2,5,%s,%s,false)""",(old,old,now))
        pg.commit()
        with pg.cursor() as cur:
            result=reconcile(cur,s,now)
            check(result["orders_status"]==result["gps_status"]=="MISMATCH",str(result))
            check(result["orders"]["missing"]==result["gps"]["missing"]==1,str(result))
            cur.execute("""SELECT count(*) FROM technical.pipeline_metrics
                WHERE metric_name='analytics_reconciliation_match' AND severity='ALERT'""")
            check(cur.fetchone()[0]==2,"Missing durable alert metrics")
        pg.commit()
        print("[PASS] Mature missing order and GPS detected; ALERT metrics persisted.",flush=True)
        # deliberately damage a disposable published mart to prove logical DQ checks.
        s.command("INSERT INTO marts.fact_deliveries SELECT * FROM marts.fact_deliveries WHERE order_id="+str(one))
        with pg.cursor() as cur:
            dq=check_quality(cur,s,now)
            check(dq["delivery_duplicate_orders"]==1,str(dq))
        pg.commit()
        print("[PASS] Duplicate published fact signalled as quality violation.",flush=True)
        print("S6a.03 DATA QUALITY & RECONCILIATION ACCEPTANCE PASSED",flush=True)
    finally:
        pg.close()
        a.close()
        s.close()


if __name__=="__main__":
    main()
