-- S1.03: run once, with writers stopped, on a backed-up V1 schema.
-- Fresh Docker initialization uses UTC. Existing databases: explicitly
-- pass -v historical_tz=... after confirming the historical timezone.
\if :{?historical_tz}
\else
\set historical_tz UTC
\endif
BEGIN;
SET LOCAL TIME ZONE 'UTC';
SELECT set_config('fleet.historical_tz', :'historical_tz', true);
LOCK TABLE orders, outbox_events IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM outbox_events WHERE NOT published AND
       (NULLIF(payload->>'event_id','') IS NULL OR
        payload->>'timestamp' IS NULL OR
        payload->>'order_id' IS DISTINCT FROM aggregate_id::text OR
        payload->>'event_type' IS DISTINCT FROM event_type)) THEN
        RAISE EXCEPTION 'Pending legacy payload lacks a stable identity or required V1 fields; audit before migration';
    END IF;
    IF EXISTS (SELECT 1 FROM outbox_events WHERE NULLIF(payload->>'event_id','') IS NOT NULL
               GROUP BY payload->>'event_id' HAVING count(*) > 1) THEN
        RAISE EXCEPTION 'Duplicate historical event_id; audit before migration';
    END IF;
    IF EXISTS (SELECT 1 FROM outbox_events e LEFT JOIN orders o ON o.order_id=e.aggregate_id WHERE o.order_id IS NULL) THEN
        RAISE EXCEPTION 'Orphan outbox event';
    END IF;
END $$;
DROP TRIGGER IF EXISTS trg_orders_outbox ON orders;
DROP TRIGGER IF EXISTS trg_orders_insert_outbox ON orders;
DROP TRIGGER IF EXISTS trg_orders_update_outbox ON orders;
-- Convert only the known V1 columns, with an explicit historical zone.
DO $$
DECLARE r record;
BEGIN
    FOR r IN SELECT * FROM (VALUES
      ('drivers','created_at'), ('orders','created_at'), ('orders','updated_at'),
      ('outbox_events','created_at'), ('driver_positions','recorded_at'),
      ('invalid_events','received_at'), ('processed_events','processed_at'),
      ('alerts','created_at'), ('driver_metrics','window_start'),
      ('driver_metrics','window_end'), ('driver_metrics','created_at'),
      ('delivery_metrics','window_start'), ('delivery_metrics','window_end'),
      ('delivery_metrics','created_at')) AS cols(tbl,col)
    LOOP
      EXECUTE format('ALTER TABLE public.%I ALTER COLUMN %I TYPE timestamptz USING %I AT TIME ZONE %L',
        r.tbl,r.col,r.col,current_setting('fleet.historical_tz'));
    END LOOP;
END $$;
ALTER TABLE outbox_events ADD COLUMN event_seq integer;
WITH ranked AS (
    SELECT id, row_number() OVER (PARTITION BY aggregate_id ORDER BY created_at,id) AS seq
    FROM outbox_events
)
UPDATE outbox_events e SET event_seq=r.seq FROM ranked r WHERE e.id=r.id;
ALTER TABLE orders ADD COLUMN event_seq integer NOT NULL DEFAULT 0,
                   ADD COLUMN assigned_at timestamptz;
UPDATE orders o SET event_seq=s.seq FROM (
    SELECT aggregate_id,max(event_seq) AS seq FROM outbox_events GROUP BY aggregate_id
) s WHERE o.order_id=s.aggregate_id;
UPDATE orders o SET assigned_at=COALESCE((
    SELECT min(e.created_at) FROM outbox_events e
    WHERE e.aggregate_id=o.order_id AND e.event_type='ORDER_ACCEPTED'
), o.updated_at) WHERE o.driver_id IS NOT NULL;
ALTER TABLE outbox_events RENAME COLUMN aggregate_type TO aggregatetype;
ALTER TABLE outbox_events RENAME COLUMN aggregate_id TO aggregateid;
ALTER TABLE outbox_events RENAME COLUMN event_type TO type;
ALTER TABLE outbox_events ALTER COLUMN aggregateid TYPE varchar USING aggregateid::varchar;
UPDATE outbox_events SET aggregatetype='orders';
DROP INDEX IF EXISTS idx_outbox_events_unpublished;
ALTER TABLE outbox_events ALTER COLUMN id DROP DEFAULT;
-- Ordered UUID mapping for legacy serial IDs: preserves tie ordering.
-- Legacy payload event_id and processed_events are deliberately unchanged.
ALTER TABLE outbox_events ALTER COLUMN id TYPE uuid
    USING ('00000000-0000-4000-8000-' || lpad(to_hex(id),12,'0'))::uuid;
ALTER TABLE outbox_events ALTER COLUMN id SET DEFAULT gen_random_uuid(),
    ALTER COLUMN event_seq SET NOT NULL,
    ADD CONSTRAINT outbox_aggregate_seq_unique UNIQUE (aggregateid,event_seq);
CREATE INDEX idx_outbox_events_unpublished ON outbox_events(created_at,id) WHERE NOT published;
-- Keep V1 event names and fields until Sprint 2. BEFORE trigger sets the
-- order sequence and assignment in the same transaction as the outbox.
CREATE OR REPLACE FUNCTION fn_orders_to_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE v_id uuid; v_type varchar(30); v_at timestamptz;
BEGIN
    IF TG_OP='UPDATE' THEN
        NEW.event_seq := OLD.event_seq;
        IF OLD.status IS NOT DISTINCT FROM NEW.status THEN
            RETURN NEW;
        END IF;
        NEW.event_seq := OLD.event_seq + 1;
        v_type := 'ORDER_' || NEW.status;
    ELSE
        NEW.event_seq := 1;
        v_type := 'ORDER_CREATED';
    END IF;
    v_at := clock_timestamp();
    IF NEW.status='ACCEPTED' AND NEW.driver_id IS NOT NULL AND NEW.assigned_at IS NULL THEN
        NEW.assigned_at := v_at;
    END IF;
    v_id := gen_random_uuid();
    INSERT INTO outbox_events(id,aggregatetype,aggregateid,type,event_seq,payload,created_at)
    VALUES(v_id,'orders',NEW.order_id::varchar,v_type,NEW.event_seq,
      jsonb_build_object('event_id',v_id,'event_type',v_type,'order_id',NEW.order_id,
        'driver_id',NEW.driver_id,'status',NEW.status,'event_seq',NEW.event_seq,
        'assigned_at',to_char(NEW.assigned_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),'timestamp',to_char(v_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')),v_at);
    RETURN NEW;
END $$;
CREATE TRIGGER trg_orders_outbox BEFORE INSERT OR UPDATE ON orders
FOR EACH ROW EXECUTE FUNCTION fn_orders_to_outbox();
COMMIT;
