DO $$
BEGIN
  IF (SELECT count(*) FROM outbox_events)<>(SELECT count(*) FROM s103_expected_outbox) OR EXISTS (
    SELECT 1 FROM s103_expected_outbox x LEFT JOIN outbox_events e ON e.id=('00000000-0000-4000-8000-'||lpad(to_hex(x.id),12,'0'))::uuid
    WHERE e.id IS NULL OR (e.aggregateid,e.type,e.payload,e.published,e.created_at,e.event_seq) IS DISTINCT FROM (x.aggregateid,x.type,x.payload,x.published,x.created_at,x.event_seq)
  ) THEN RAISE EXCEPTION 'Historical Outbox changed'; END IF;
  IF EXISTS (SELECT event_id,event_type,processed_at AT TIME ZONE 'UTC' FROM processed_events EXCEPT SELECT event_id,event_type,processed_at FROM s103_expected_processed)
    OR (SELECT count(*) FROM processed_events)<>(SELECT count(*) FROM s103_expected_processed) THEN RAISE EXCEPTION 'Processed event history changed'; END IF;
  IF EXISTS (SELECT 1 FROM s103_expected_orders x LEFT JOIN orders o USING(order_id) WHERE o.order_id IS NULL OR (o.driver_id,o.status,o.created_at,o.updated_at,o.assigned_at) IS DISTINCT FROM (x.driver_id,x.status,x.created_at,x.updated_at,x.assigned_at)) THEN RAISE EXCEPTION 'Order history changed'; END IF;
  RAISE NOTICE 'PASS: V1 rows, IDs, timestamps, assignments and published flags preserved';
END $$;
