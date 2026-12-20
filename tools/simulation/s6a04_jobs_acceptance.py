"""Check real scheduled publication, common GPS lock, reconciliation and recovery."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import os
import sys
import time

import psycopg2

from delivery_shared.analytics_jobs import ANALYTICS_JOBS, GPS_WRITER_LOCK
from delivery_shared.scheduler import LOCK_NAMESPACE
from s6a03_reconciliation_acceptance import (
    check, client, create_order, cancel_order, history, raw_order, insert_orders, insert_gps,
)


def connect():
    return psycopg2.connect(host="postgres", port=5432, dbname=os.environ["POSTGRES_DB"],
                            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
                            connect_timeout=5)


def wait(description, predicate, timeout=120):
    end = time.monotonic()+timeout
    while time.monotonic()<end:
        if predicate():
            print("[PASS] "+description, flush=True)
            return
        time.sleep(0.5)
    raise RuntimeError("Timeout: "+description)


def delivered(cur, oid, start, minutes):
    for status, delay in (("ASSIGNED",5),("PICKED_UP",10),("IN_TRANSIT",15),("DELIVERED",minutes)):
        if status=="ASSIGNED":
            cur.execute("UPDATE orders SET status=%s,driver_id=1,updated_at=%s WHERE order_id=%s",
                        (status,start+timedelta(minutes=delay),oid))
        else:
            cur.execute("UPDATE orders SET status=%s,updated_at=%s WHERE order_id=%s",
                        (status,start+timedelta(minutes=delay),oid))


def gps_pg(cur, event_id, stamp, received, speed=30):
    cur.execute("""INSERT INTO driver_positions(driver_id,latitude,longitude,speed,recorded_at,
        event_id,schema_version,gps_accuracy_m,produced_at,received_at,unknown_driver)
        VALUES(1,0,0,%s,%s,%s,2,5,%s,%s,false)""",(speed,stamp,event_id,stamp,received))


def gps_raw(event_id, stamp, received, version, speed=30):
    return (event_id,2,1,stamp,received,0.,0.,float(speed),5.,version)


def statuses(pg):
    with pg.cursor() as cur:
        cur.execute("""SELECT DISTINCT ON (tags->>'stream') tags->>'stream',tags->>'status'
            FROM technical.pipeline_metrics WHERE metric_name='analytics_reconciliation_match'
            ORDER BY tags->>'stream',metric_id DESC""")
        return dict(cur.fetchall())


def repeated(pg):
    with pg.cursor() as cur:
        cur.execute("""SELECT tags->>'job',count(*) FROM technical.pipeline_metrics
            WHERE metric_name='job_execution' AND tags->>'status'='SUCCESS' GROUP BY 1""")
        counts=dict(cur.fetchall())
    return all(counts.get(job,0)>=2 for job in ANALYTICS_JOBS)


def post_quality(pg):
    with pg.cursor() as cur:
        cur.execute("""SELECT count(DISTINCT tags->>'check') FROM technical.pipeline_metrics
            WHERE metric_name='analytics_dq_violations' AND value=0""")
        checks=cur.fetchone()[0]
        cur.execute("""SELECT count(DISTINCT tags->>'check') FROM technical.pipeline_metrics
            WHERE metric_name='analytics_dq_coverage'""")
        coverage=cur.fetchone()[0]
        cur.execute("""SELECT count(DISTINCT tags->>'stream') FROM technical.pipeline_metrics
            WHERE metric_name='analytics_freshness_mart_coverage_age_seconds' AND value IS NOT NULL""")
        streams=cur.fetchone()[0]
    return checks==14 and coverage==8 and streams==2


def main():
    check(os.environ.get("S6A04_ISOLATED")=="1" and os.environ.get("POSTGRES_DB")=="fleet_s6a04_jobs",
          "Disposable stack required")
    a,bi=client("analytics"),client("bi")
    pg=connect()
    pg.autocommit=True
    now=datetime.now(timezone.utc).replace(microsecond=0)
    old=now-timedelta(hours=3)
    earlier=now-timedelta(days=2)
    recent=now-timedelta(minutes=2)

    def gps_ids():
        return {r[0] for r in bi.query("SELECT event_id FROM marts.v_gps_analytics").result_rows}

    def gps_flags(eid):
        return bi.query("SELECT dq_flag FROM marts.v_gps_analytics WHERE event_id={id:String}",
                        parameters={"id":eid}).result_rows

    try:
        if sys.argv[1:]==["verify-full"]:
            with pg.cursor() as cur:
                cur.execute("""SELECT count(*) FROM technical.pipeline_metrics
                    WHERE metric_name='job_execution' AND tags->>'job'='analytics_gps_full'
                    AND tags->>'status'='SUCCESS'""")
                check(cur.fetchone()[0]==1,"Full rebuild audit missing")
            check(bi.query("SELECT count(),uniqExact(event_id) FROM marts.v_gps_analytics").result_rows==[(5,5)],
                  "Full rebuild changed GPS grain")
            print("[PASS] On-demand full rebuild audited; five unique GPS facts.",flush=True)
            return

        pg.autocommit=False
        with pg.cursor() as cur:
            first=create_order(cur,old,Decimal("100.25"))
            second=create_order(cur,old,Decimal("30.10"))
            cancelled=create_order(cur,now-timedelta(minutes=35),Decimal("10.05"))
            delivered(cur,first,old,30)
            delivered(cur,second,old,90)
            cancel_order(cur,cancelled,now-timedelta(minutes=5))
            payloads=history(cur,[first,second,cancelled],now)
            gps_pg(cur,"old-base",earlier,now)
            gps_pg(cur,"old-next",earlier+timedelta(minutes=10),now)
            gps_pg(cur,"recent",recent,now)
        pg.commit()
        pg.autocommit=True
        orders=[raw_order(p,now,i+1) for i,p in enumerate(payloads)]
        insert_orders(a,orders+[(*orders[0][:-1],100)])
        insert_gps(a,[gps_raw("old-base",earlier,now,1),
                      gps_raw("old-next",earlier+timedelta(minutes=10),now,2),
                      gps_raw("recent",recent,now,3),
                      gps_raw("recent",recent,now,4)])

        wait("scheduled marts: three orders, two delivered (one late), exact gross/net MAD, logical replay",
             lambda: bi.query("""SELECT orders,delivered,on_time_deliveries,late_deliveries,
                 cancelled,gross_amount_mad,net_amount_mad FROM marts.v_delivery_kpi""").result_rows
                 ==[(3,2,1,1,1,Decimal("140.40"),Decimal("130.35"))])
        wait("rolling and daily GPS publication",lambda:gps_ids()=={"old-base","old-next","recent"})
        wait("automatic quality and freshness metrics",lambda:post_quality(pg))
        wait("automatic reconciliation MATCH for both streams",lambda:statuses(pg)=={"orders":"MATCH","gps":"MATCH"})
        wait("all ten jobs have two successful audited executions",lambda:repeated(pg))

        # Hold the same PG lock as every staging writer. Submit an old point
        # while held; a scheduled job starts but must not publish it yet.
        locker=connect()
        locker.autocommit=True
        late=earlier+timedelta(minutes=5)
        try:
            with locker.cursor() as lock:
                lock.execute("SELECT pg_advisory_lock(%s,%s)",(LOCK_NAMESPACE,GPS_WRITER_LOCK))
                lock.execute("SELECT clock_timestamp()")
                mark=lock.fetchone()[0]
                gps_pg_cursor=pg.cursor()
                try:
                    gps_pg(gps_pg_cursor,"old-late",late,datetime.now(timezone.utc),150)
                finally:
                    gps_pg_cursor.close()
                insert_gps(a,[gps_raw("old-late",late,datetime.now(timezone.utc),5,150)])

                def started():
                    with pg.cursor() as cur:
                        cur.execute("""SELECT count(*) FROM technical.pipeline_metrics
                            WHERE metric_name='job_started' AND measured_at>%s
                                AND tags->>'job' IN ('analytics_gps_mart','analytics_gps_late_days')""",(mark,))
                        return cur.fetchone()[0]>0
                wait("GPS writer attempted while common advisory lock held",started,timeout=30)
                check("old-late" not in gps_ids(),"GPS writer bypassed common lock")
                print("[PASS] Shared PG lock prevents staging publication while held.",flush=True)
        finally:
            locker.close()
        wait("daily correction of >24h late point after lock release",
             lambda:len(gps_flags("old-late"))==1 and set(gps_flags("old-late")[0][0])
                    =={"LATE_EVENT","ANOMALOUS_SPEED"})
        check(bi.query("SELECT count(),uniqExact(event_id) FROM marts.v_gps_analytics").result_rows==[(4,4)],
              "GPS duplicate")
        # Introduce one mature discrepancy and then supply the corresponding
        # analytical observation; the scheduler must emit ALERT and recover.
        missing=now-timedelta(minutes=30)
        with pg.cursor() as cur:
            gps_pg(cur,"mature-missing",missing,datetime.now(timezone.utc))
        wait("scheduled reconciliation detects mature missing GPS",lambda:statuses(pg).get("gps")=="MISMATCH")
        with pg.cursor() as cur:
            cur.execute("""SELECT count(*) FROM technical.pipeline_metrics
                WHERE metric_name='analytics_reconciliation_match' AND tags->>'stream'='gps'
                  AND severity='ALERT'""")
            check(cur.fetchone()[0]>0,"No durable ALERT")
        insert_gps(a,[gps_raw("mature-missing",missing,datetime.now(timezone.utc),6)])
        wait("scheduled reconciliation returns MATCH after fixture catch-up",
             lambda:statuses(pg)=={"orders":"MATCH","gps":"MATCH"} and "mature-missing" in gps_ids())
        check(bi.query("SELECT count(),uniqExact(event_id) FROM marts.v_gps_analytics").result_rows==[(5,5)],
              "GPS logical grain failed")
        print("S6a.04 ANALYTICS JOBS ACCEPTANCE PASSED",flush=True)
    finally:
        pg.close()
        a.close()
        bi.close()


if __name__=="__main__":
    main()
