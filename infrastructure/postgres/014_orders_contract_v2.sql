-- S2.02: apply once after 013, with all writers/consumers stopped and backup.
BEGIN;
SET LOCAL TIME ZONE 'UTC';
LOCK TABLE orders, outbox_events, processed_events IN ACCESS EXCLUSIVE MODE;
DROP TRIGGER trg_orders_outbox ON orders;

-- Only rows present at migration are entitled to compatibility.
ALTER TABLE orders ADD COLUMN legacy_order boolean NOT NULL DEFAULT true;
ALTER TABLE orders ALTER COLUMN legacy_order SET DEFAULT false;
ALTER TABLE orders DROP CONSTRAINT orders_status_check;
UPDATE orders SET status=CASE status WHEN 'ACCEPTED' THEN 'ASSIGNED'
    WHEN 'DELIVERING' THEN 'IN_TRANSIT' ELSE status END
WHERE status IN ('ACCEPTED','DELIVERING');
ALTER TABLE orders ADD CONSTRAINT orders_status_check CHECK (status IN
    ('CREATED','ASSIGNED','PICKED_UP','IN_TRANSIT','DELIVERED','CANCELLED')),
    ADD CONSTRAINT orders_v2_required CHECK (legacy_order OR (
        merchant_id IS NOT NULL AND zone_id IS NOT NULL AND amount IS NOT NULL
        AND currency IS NOT NULL AND promised_at IS NOT NULL));

-- Existing active rows must be able to follow the new assignment rules.
-- Do not manufacture an assignment or change a historical payload to repair bad data.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM orders WHERE
        (status IN ('ASSIGNED','PICKED_UP','IN_TRANSIT') AND
         (driver_id IS NULL OR assigned_at IS NULL)) OR
        (status='CREATED' AND (driver_id IS NOT NULL OR assigned_at IS NOT NULL))) THEN
        RAISE EXCEPTION 'Inconsistent active legacy assignment; audit before migration 014';
    END IF;
    IF EXISTS (SELECT 1 FROM outbox_events GROUP BY aggregateid
        HAVING min(event_seq)<>1 OR max(event_seq)<>count(*)) OR EXISTS (
        SELECT 1 FROM orders o WHERE o.event_seq IS DISTINCT FROM COALESCE(
            (SELECT max(e.event_seq) FROM outbox_events e WHERE e.aggregateid=o.order_id::text),0)) THEN
        RAISE EXCEPTION 'Historical sequence inconsistent; audit before migration 014';
    END IF;
END $$;

CREATE TABLE order_status_history (
    order_id integer NOT NULL REFERENCES orders(order_id),
    event_seq integer NOT NULL CHECK (event_seq>0),
    event_id varchar(50) UNIQUE, -- some already-published V1 payloads lack an ID
    event_type varchar(30) NOT NULL,
    schema_version integer NOT NULL CHECK (schema_version IN (1,2)),
    status varchar(20) NOT NULL CHECK (status IN
        ('CREATED','ASSIGNED','PICKED_UP','IN_TRANSIT','DELIVERED','CANCELLED')),
    driver_id integer,
    event_time timestamptz NOT NULL,
    produced_at timestamptz NOT NULL,
    received_at timestamptz, -- unknown for migration-only historical records
    legacy_order boolean NOT NULL,
    PRIMARY KEY (order_id,event_seq)
);

-- Backfill history from the transaction source, not by replaying Kafka.
-- event_seq from 012 is authoritative; old payloads and publication flags are untouched.
INSERT INTO order_status_history(order_id,event_seq,event_id,event_type,schema_version,
    status,driver_id,event_time,produced_at,legacy_order)
SELECT e.aggregateid::integer,e.event_seq,NULLIF(e.payload->>'event_id',''),e.type,1,
    CASE e.payload->>'status' WHEN 'ACCEPTED' THEN 'ASSIGNED'
        WHEN 'DELIVERING' THEN 'IN_TRANSIT' ELSE e.payload->>'status' END,
    (e.payload->>'driver_id')::integer,
    COALESCE((e.payload->>'timestamp')::timestamptz,e.created_at),e.created_at,true
FROM outbox_events e;

CREATE OR REPLACE FUNCTION fn_orders_to_outbox() RETURNS trigger
LANGUAGE plpgsql SET timezone='UTC' AS $$
DECLARE v_id uuid; v_type varchar(30); v_at timestamptz; v_version integer;
BEGIN
    v_at := clock_timestamp();
    IF TG_OP='INSERT' THEN
        IF NEW.legacy_order OR NEW.status <> 'CREATED' OR NEW.driver_id IS NOT NULL
            OR NEW.assigned_at IS NOT NULL OR NEW.delivered_at IS NOT NULL
            OR NEW.cancellation_reason IS NOT NULL THEN
            RAISE EXCEPTION 'New order must start CREATED, without assignment or terminal facts' USING ERRCODE='23514';
        END IF;
        IF NEW.customer_id <= 0 OR NEW.merchant_id IS NULL OR NEW.zone_id IS NULL OR NEW.amount IS NULL
            OR NEW.currency IS NULL OR NEW.promised_at IS NULL THEN
            RAISE EXCEPTION 'Missing required V2 business fields' USING ERRCODE='23514';
        END IF;
        NEW.event_seq := 1;
        NEW.updated_at := NEW.created_at;
        v_type := 'ORDER_CREATED';
    ELSE
        IF NEW.legacy_order IS DISTINCT FROM OLD.legacy_order OR
            (NEW.order_id,NEW.customer_id,NEW.created_at,NEW.merchant_id,NEW.zone_id,
             NEW.amount,NEW.currency,NEW.promised_at) IS DISTINCT FROM
            (OLD.order_id,OLD.customer_id,OLD.created_at,OLD.merchant_id,OLD.zone_id,
             OLD.amount,OLD.currency,OLD.promised_at) THEN
            RAISE EXCEPTION 'Order identity and creation facts are immutable' USING ERRCODE='23514';
        END IF;
        IF NEW.assigned_at IS DISTINCT FROM OLD.assigned_at OR
            NEW.delivered_at IS DISTINCT FROM OLD.delivered_at THEN
            RAISE EXCEPTION 'Assignment and delivery timestamps are managed by the trigger' USING ERRCODE='23514';
        END IF;
        IF NOT (OLD.status='CREATED' AND NEW.status='ASSIGNED') AND
            NEW.driver_id IS DISTINCT FROM OLD.driver_id THEN
            RAISE EXCEPTION 'Reassignment is outside V2.4' USING ERRCODE='23514';
        END IF;
        IF NEW.status <> 'CANCELLED' OR OLD.status='CANCELLED' THEN
            IF NEW.cancellation_reason IS DISTINCT FROM OLD.cancellation_reason THEN
                RAISE EXCEPTION 'Cancellation reason only changes on cancellation' USING ERRCODE='23514';
            END IF;
        END IF;
        NEW.event_seq := OLD.event_seq;
        IF NEW.status IS NOT DISTINCT FROM OLD.status THEN
            NEW.updated_at := OLD.updated_at;
            RETURN NEW;
        END IF;
        IF NOT ((OLD.status='CREATED' AND NEW.status IN ('ASSIGNED','CANCELLED')) OR
            (OLD.status='ASSIGNED' AND NEW.status IN ('PICKED_UP','CANCELLED')) OR
            (OLD.status='PICKED_UP' AND NEW.status IN ('IN_TRANSIT','CANCELLED')) OR
            (OLD.status='IN_TRANSIT' AND NEW.status IN ('DELIVERED','CANCELLED'))) THEN
            RAISE EXCEPTION 'Forbidden transition % -> %',OLD.status,NEW.status USING ERRCODE='23514';
        END IF;
        -- Historical generator can supply a business instant; normal writes use the clock.
        IF NEW.updated_at IS NOT DISTINCT FROM OLD.updated_at THEN NEW.updated_at := v_at; END IF;
        IF NEW.updated_at < OLD.updated_at OR NEW.updated_at < NEW.created_at THEN
            RAISE EXCEPTION 'Nonmonotonic event time' USING ERRCODE='23514';
        END IF;
        IF NEW.status='ASSIGNED' THEN
            IF NEW.driver_id IS NULL THEN RAISE EXCEPTION 'Assignment requires a driver' USING ERRCODE='23514'; END IF;
            NEW.assigned_at := NEW.updated_at;
        ELSIF NEW.status='DELIVERED' THEN
            NEW.delivered_at := NEW.updated_at;
        ELSIF NEW.status='CANCELLED' THEN
            IF NEW.cancellation_reason IS NULL OR btrim(NEW.cancellation_reason)='' THEN
                RAISE EXCEPTION 'Cancellation requires a reason' USING ERRCODE='23514';
            END IF;
        END IF;
        NEW.event_seq := OLD.event_seq + 1;
        v_type := 'ORDER_STATUS_CHANGED';
    END IF;
    IF (NEW.driver_id IS NOT NULL AND NEW.driver_id <= 0)
        OR (NEW.merchant_id IS NOT NULL AND NEW.merchant_id <= 0)
        OR (NEW.zone_id IS NOT NULL AND NEW.zone_id <= 0)
        OR NOT isfinite(NEW.created_at) OR NOT isfinite(NEW.updated_at)
        OR (NEW.promised_at IS NOT NULL AND (NOT isfinite(NEW.promised_at) OR NEW.promised_at<NEW.created_at))
        OR NEW.updated_at>v_at THEN
        RAISE EXCEPTION 'Invalid business timestamp' USING ERRCODE='23514';
    END IF;
    v_id := gen_random_uuid();
    v_version := CASE WHEN NEW.legacy_order THEN 1 ELSE 2 END;
    INSERT INTO outbox_events(id,aggregatetype,aggregateid,type,event_seq,payload,created_at)
    VALUES(v_id,'orders',NEW.order_id::text,v_type,NEW.event_seq,
        jsonb_build_object('event_id',v_id,'event_type',v_type,'schema_version',v_version,
            'legacy_order',NEW.legacy_order,'order_id',NEW.order_id,'event_seq',NEW.event_seq,
            'customer_id',NEW.customer_id,'merchant_id',NEW.merchant_id,'zone_id',NEW.zone_id,
            'driver_id',NEW.driver_id,'assigned_at',NEW.assigned_at,'amount',NEW.amount,
            'currency',NEW.currency,'status',NEW.status,'created_at',NEW.created_at,
            'promised_at',NEW.promised_at,'delivered_at',NEW.delivered_at,
            'cancellation_reason',NEW.cancellation_reason,'event_time',NEW.updated_at,
            'produced_at',v_at),v_at);
    RETURN NEW;
END $$;
CREATE TRIGGER trg_orders_outbox BEFORE INSERT OR UPDATE ON orders
FOR EACH ROW EXECUTE FUNCTION fn_orders_to_outbox();
COMMIT;
