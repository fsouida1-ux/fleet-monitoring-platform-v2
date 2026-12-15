DO $$ BEGIN
    IF (SELECT count(*) FROM orders) <> (SELECT count(*) FROM s202_before_orders) OR EXISTS (
        SELECT 1 FROM s202_before_orders b LEFT JOIN orders o USING(order_id)
        WHERE o.order_id IS NULL OR NOT o.legacy_order OR
        (to_jsonb(o)-'legacy_order'-'status') IS DISTINCT FROM (to_jsonb(b)-'status') OR
        o.status IS DISTINCT FROM CASE b.status WHEN 'ACCEPTED' THEN 'ASSIGNED'
            WHEN 'DELIVERING' THEN 'IN_TRANSIT' ELSE b.status END
    ) THEN RAISE EXCEPTION 'Unexpected order mutation'; END IF;
    IF EXISTS (SELECT * FROM outbox_events EXCEPT SELECT * FROM s202_before_outbox)
        OR EXISTS (SELECT * FROM s202_before_outbox EXCEPT SELECT * FROM outbox_events)
        OR EXISTS (SELECT * FROM processed_events EXCEPT SELECT * FROM s202_before_processed)
        OR EXISTS (SELECT * FROM s202_before_processed EXCEPT SELECT * FROM processed_events) THEN
        RAISE EXCEPTION 'Historical payload, ID or published flag changed'; END IF;
    IF (SELECT count(*) FROM order_status_history) <> (SELECT count(*) FROM s202_before_outbox) THEN
        RAISE EXCEPTION 'Incomplete historical backfill'; END IF;
    RAISE NOTICE 'PASS S2.02: historical facts, IDs, payloads and publication flags preserved';
END $$;
