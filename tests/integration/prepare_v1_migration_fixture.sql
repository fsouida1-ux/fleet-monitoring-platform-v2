-- Only for the disposable V1 database initialized with scripts 001-011.
BEGIN;
-- Simulate the original V1 producer having published three rows.
UPDATE outbox_events SET published=true WHERE id IN (SELECT id FROM outbox_events ORDER BY id LIMIT 3);
-- Historical published rows may have no event_id (original trigger).
UPDATE outbox_events SET payload=payload-'event_id' WHERE id=(SELECT min(id) FROM outbox_events);
INSERT INTO processed_events(event_id,event_type)
SELECT payload->>'event_id',event_type FROM outbox_events WHERE published AND payload ? 'event_id';
CREATE TABLE s103_expected_outbox AS
SELECT id, aggregate_id::text AS aggregateid, event_type AS type, payload, published,
       created_at AT TIME ZONE 'UTC' AS created_at,
       row_number() OVER(PARTITION BY aggregate_id ORDER BY created_at,id) AS event_seq
FROM outbox_events;
CREATE TABLE s103_expected_processed AS SELECT * FROM processed_events;
CREATE TABLE s103_expected_orders AS SELECT o.order_id,o.driver_id,o.status,o.created_at AT TIME ZONE 'UTC' AS created_at,
    o.updated_at AT TIME ZONE 'UTC' AS updated_at,
    CASE WHEN o.driver_id IS NOT NULL THEN COALESCE((SELECT min(e.created_at) FROM outbox_events e WHERE e.aggregate_id=o.order_id AND e.event_type='ORDER_ACCEPTED'),o.updated_at) AT TIME ZONE 'UTC' END AS assigned_at
FROM orders o;
COMMIT;
