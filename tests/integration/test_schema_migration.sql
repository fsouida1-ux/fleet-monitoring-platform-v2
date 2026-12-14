-- Execute after migration, on a disposable database, with services stopped.
BEGIN;
DO $$
DECLARE v_order integer; v_seq integer; v_assigned timestamptz;
BEGIN
    IF (SELECT count(*) FROM information_schema.columns WHERE table_schema='public'
        AND table_name IN ('drivers','orders','outbox_events','driver_positions','invalid_events','processed_events','alerts','driver_metrics','delivery_metrics')
        AND data_type='timestamp without time zone') <> 0 THEN
        RAISE EXCEPTION 'Naive timestamp remains';
    END IF;
    IF (SELECT data_type FROM information_schema.columns WHERE table_schema='public' AND table_name='outbox_events' AND column_name='id') IS DISTINCT FROM 'uuid' THEN
        RAISE EXCEPTION 'Outbox id not UUID';
    END IF;
    IF EXISTS (SELECT 1 FROM outbox_events GROUP BY aggregateid HAVING min(event_seq)<>1 OR max(event_seq)<>count(*) OR count(DISTINCT event_seq)<>count(*)) THEN
        RAISE EXCEPTION 'Invalid historical sequence';
    END IF;
    IF EXISTS (SELECT 1 FROM orders o WHERE o.event_seq IS DISTINCT FROM COALESCE((SELECT max(e.event_seq) FROM outbox_events e WHERE e.aggregateid=o.order_id::text),0)) THEN
        RAISE EXCEPTION 'Order sequence mismatch';
    END IF;
    IF EXISTS (SELECT 1 FROM orders WHERE driver_id IS NOT NULL AND assigned_at IS NULL) THEN
        RAISE EXCEPTION 'Missing assignment timestamp';
    END IF;
    INSERT INTO orders(customer_id) VALUES (999003) RETURNING order_id INTO v_order;
    UPDATE orders SET status='ACCEPTED', driver_id=1 WHERE order_id=v_order RETURNING event_seq,assigned_at INTO v_seq,v_assigned;
    IF v_seq<>2 OR v_assigned IS NULL THEN RAISE EXCEPTION 'Assignment or sequence failed'; END IF;
    IF (SELECT count(*) FROM outbox_events WHERE aggregateid=v_order::text AND payload->>'event_id'=id::text AND (payload->>'event_seq')::integer=event_seq)=2 THEN
        RAISE NOTICE 'PASS: new identities and sequences';
    ELSE RAISE EXCEPTION 'New identities or sequences inconsistent'; END IF;
    UPDATE orders SET updated_at=now() WHERE order_id=v_order;
    IF (SELECT event_seq FROM orders WHERE order_id=v_order)<>2 THEN RAISE EXCEPTION 'Sequence changed without status change'; END IF;
END $$;
ROLLBACK;
