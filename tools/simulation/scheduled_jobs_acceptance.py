"""S3.05: real offset lag while the consumer is stopped and after recovery."""
import argparse
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

from kafka import KafkaProducer, TopicPartition

from delivery_shared.config import get_kafka_bootstrap_servers
from delivery_shared.kafka_producer import idempotent_producer_options
from dlq_acceptance import GROUP, GPS, connection, consumer, payload, require
from reliable_consumer_acceptance import query, wait_for, committed, assert_dlq_empty, assert_effects

TP = TopicPartition(GPS,0)
IDS = [str(uuid5(NAMESPACE_URL,f"fleet-s305-gps-{i}")) for i in range(6)]


def publish(indices, first_offset=None):
    producer = KafkaProducer(bootstrap_servers=get_kafka_bootstrap_servers(),
                             **idempotent_producer_options())
    try:
        at = datetime.now(timezone.utc)-timedelta(seconds=1)
        for n, i in enumerate(indices):
            event = dict(event_id=IDS[i],event_type="GPS_UPDATE",schema_version=2,
                         driver_id=2100501+i,latitude=33.5,longitude=-7.5,
                         speed_kmh=40,gps_accuracy_m=8,event_time=at.isoformat(),
                         produced_at=datetime.now(timezone.utc).isoformat())
            offset = producer.send(GPS,key=str(event["driver_id"]).encode(),
                                   value=payload(event),partition=0).get(timeout=20).offset
            require(offset==(i if first_offset is None else first_offset+n),
                    "Unexpected physical offset in isolated topic")
    finally:
        producer.close(timeout=5)


def latest(conn, name):
    return query(conn,"""SELECT value,tags FROM technical.pipeline_metrics
        WHERE metric_name=%s ORDER BY metric_id DESC LIMIT 1""",(name,))


def expect_lag(conn, value):
    def matches():
        rows = latest(conn,"consumer_lag")
        if not rows:
            return False
        measured,tags = rows[0]
        return measured == value and tags["status"]=="OK" and tags["partitions"]==6
    wait_for(f"measured consumer lag={value}",matches,timeout=60)


def effects(conn):
    return dict(query(conn,"""SELECT event_id,count(*) FROM processed_events
        WHERE consumer_group=%s AND event_id=ANY(%s) GROUP BY event_id""",(GROUP,IDS[:4])))



def metric_total(conn, name):
    return query(conn, """SELECT COALESCE(sum(value),0)
        FROM technical.pipeline_metrics WHERE metric_name=%s
          AND tags->>'consumer_group'=%s AND tags->>'kind'='delta'""",
        (name,GROUP))[0][0]


def check_counters(conn, reader):
    wait_for("four durable writes counted",lambda:metric_total(conn,"messages_written")==4,timeout=30)
    publish([0],first_offset=4)
    wait_for("duplicate committed",lambda:committed(reader,TP)==5)
    wait_for("duplicate counted",lambda:metric_total(conn,"messages_duplicate")>=1,timeout=30)
    require(metric_total(conn,"messages_written")==4,"Duplicate counted as a write")
    require(metric_total(conn,"messages_read")>=5,"Missing deliveries")
    # Nontransactional sequence proves the independent metrics insert failed.
    query(conn,"CREATE SEQUENCE s305_metric_failures")
    query(conn,"""CREATE FUNCTION s305_fail_metrics() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.metric_name='messages_written' THEN
            PERFORM nextval('s305_metric_failures');
            RAISE EXCEPTION 'simulated monitoring failure';
          END IF;
          RETURN NEW;
        END; $$""")
    query(conn,"""CREATE TRIGGER s305_fail_metrics BEFORE INSERT ON technical.pipeline_metrics
                  FOR EACH ROW EXECUTE FUNCTION s305_fail_metrics()""")
    try:
        publish([4],first_offset=5)
        wait_for("metric write actually failed",lambda:query(conn,
                 "SELECT is_called FROM s305_metric_failures")[0][0],timeout=30)
        wait_for("business still committed",lambda:committed(reader,TP)==6)
        assert_effects(conn,IDS[:5])
        require(metric_total(conn,"messages_written")==4,"Failed metric unexpectedly persisted")
    finally:
        query(conn,"DROP TRIGGER s305_fail_metrics ON technical.pipeline_metrics")
        query(conn,"DROP FUNCTION s305_fail_metrics()")
        query(conn,"DROP SEQUENCE s305_metric_failures")
    publish([5],first_offset=6)
    wait_for("new event committed",lambda:committed(reader,TP)==7)
    wait_for("metrics recovered",lambda:metric_total(conn,"messages_written")==5,timeout=30)
    assert_effects(conn,IDS)
    expect_lag(conn,0)
    print("PASS: duplicate counted; independent metric write failed; business committed; metrics recovered",flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated",action="store_true",required=True)
    parser.add_argument("--phase",choices=("bootstrap","backlog","drained"),required=True)
    phase = parser.parse_args().phase
    require(get_kafka_bootstrap_servers()=="kafka:19092","Expected isolated Kafka")
    conn = connection()
    conn.autocommit = True
    reader = None
    try:
        require(query(conn,"SELECT current_database()")[0][0]=="fleet_s305","Expected isolated DB")
        reader = consumer(GROUP)
        if phase=="bootstrap":
            require(reader.end_offsets([TP],timeout_ms=10000)[TP]==0,"Expected empty topic")
            publish([0])
            wait_for("baseline committed",lambda:committed(reader,TP)==1)
            expect_lag(conn,0)
            print("PASS: baseline committed, lag=0",flush=True)
        elif phase=="backlog":
            require(committed(reader,TP)==1,"Unexpected offset before backlog")
            publish([1,2,3])
            expect_lag(conn,3)
            wait_for("sustained backlog alert", lambda: query(conn, """
                SELECT 1 FROM technical.pipeline_metrics WHERE metric_name='technical_alert'
                AND severity='ALERT' AND tags->>'code'='CONSUMER_LAG_HIGH' AND value=3
                LIMIT 1"""),timeout=60)
            require(committed(reader,TP)==1 and effects(conn)=={IDS[0]:1},
                    "Monitoring modified offsets or business effects")
            rows = query(conn,"""SELECT value,tags FROM technical.pipeline_metrics
                WHERE metric_name='consumer_lag_partition' AND tags->>'topic'=%s
                AND tags->>'partition'='0' ORDER BY metric_id DESC LIMIT 1""",(GPS,))
            require(rows and rows[0][0]==3 and rows[0][1]["committed_offset"]==1 and
                    rows[0][1]["end_offset"]==4,"Wrong partition lag")
            print("PASS: lag=3, end=4, committed=1; sustained lag alert; collector did not consume",flush=True)
        else:
            wait_for("resumed consumer committed",lambda:committed(reader,TP)==4)
            expect_lag(conn,0)
            assert_effects(conn,IDS[:4])
            for name in ("cdc_connector_running","cdc_lag_bytes","cdc_wal_retained_bytes"):
                wait_for(name,lambda:latest(conn,name),timeout=30)
                value,tags = latest(conn,name)[0]
                require(value is None and tags["status"]=="UNAVAILABLE","Invented CDC measurement")
            for job in ("alert_scan","consumer_lag","cdc_collection","technical_thresholds"):
                wait_for(job,lambda:query(conn,"""SELECT 1 FROM technical.pipeline_metrics
                    WHERE metric_name='job_execution' AND tags->>'job'=%s
                    AND tags->>'status'='SUCCESS' LIMIT 1""",(job,)),timeout=30)
            require(query(conn, """SELECT count(*) FROM technical.pipeline_metrics
                WHERE metric_name='technical_alert' AND tags->>'code' LIKE 'CDC_%'
                """)[0][0]==0, "Unexpected CDC alarm with disabled profile")
            assert_dlq_empty(conn,reader)
            print("PASS: four unique events, lag=0, CDC unavailable, all jobs audited",flush=True)
            check_counters(conn,reader)
            assert_dlq_empty(conn,reader)
            print("S3.05 SCHEDULER ACCEPTANCE PASS",flush=True)
    finally:
        if reader is not None:
            reader.close(autocommit=False,timeout_ms=5000)
        conn.close()


if __name__=="__main__":
    main()
