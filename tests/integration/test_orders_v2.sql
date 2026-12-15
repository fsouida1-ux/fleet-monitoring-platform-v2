-- Disposable DB after migration 014. Rollback every test modification.
BEGIN;
DO $$
DECLARE oid integer; legacy_id integer; d integer; m integer; z integer;
    seq integer; a timestamptz; v_delivered timestamptz; v_payload jsonb; n bigint;
BEGIN
    SELECT min(driver_id) INTO d FROM drivers;
    SELECT min(merchant_id) INTO m FROM merchants;
    SELECT min(zone_id) INTO z FROM zones;
    SELECT count(*) INTO n FROM outbox_events;
    -- Fresh V1 seed or historical fixture: all original payloads unchanged.
    IF EXISTS (SELECT 1 FROM orders WHERE NOT legacy_order OR status IN ('ACCEPTED','DELIVERING'))
       OR (SELECT count(*) FROM order_status_history) <> n
       OR EXISTS (SELECT 1 FROM outbox_events e LEFT JOIN order_status_history h
            ON h.order_id=e.aggregateid::integer AND h.event_seq=e.event_seq
            WHERE h.order_id IS NULL OR h.event_id IS DISTINCT FROM NULLIF(e.payload->>'event_id','')) THEN
        RAISE EXCEPTION 'Invalid historical migration';
    END IF;
    BEGIN
        INSERT INTO orders(customer_id) VALUES (91001);
        RAISE EXCEPTION 'Incomplete V2 accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN
        INSERT INTO orders(customer_id,legacy_order) VALUES (91002,true);
        RAISE EXCEPTION 'Legacy bypass accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,promised_at)
        VALUES (91003,m,z,150.25,'MAD',now()+interval '30 minutes') RETURNING order_id INTO oid;
    SELECT e.payload INTO v_payload FROM outbox_events e WHERE aggregateid=oid::text AND event_seq=1;
    IF v_payload IS NULL OR v_payload->>'schema_version' IS DISTINCT FROM '2'
        OR v_payload->>'event_type' IS DISTINCT FROM 'ORDER_CREATED'
        OR v_payload->>'amount' IS DISTINCT FROM '150.25'
        OR v_payload->>'status' IS DISTINCT FROM 'CREATED'
        OR v_payload->>'driver_id' IS NOT NULL OR v_payload->>'assigned_at' IS NOT NULL
        OR v_payload ? 'received_at' THEN RAISE EXCEPTION 'Creation contract invalid'; END IF;
    BEGIN
        UPDATE orders SET status='DELIVERED' WHERE order_id=oid;
        RAISE EXCEPTION 'Illegal jump accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN
        UPDATE orders SET status='ASSIGNED' WHERE order_id=oid;
        RAISE EXCEPTION 'Missing driver accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN
        UPDATE orders SET legacy_order=true WHERE order_id=oid;
        RAISE EXCEPTION 'Legacy marker modification accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    UPDATE orders SET status='ASSIGNED',driver_id=d WHERE order_id=oid RETURNING assigned_at,event_seq INTO a,seq;
    IF a IS NULL OR seq<>2 THEN RAISE EXCEPTION 'Assignment invalid'; END IF;
    BEGIN
        UPDATE orders SET driver_id=NULL WHERE order_id=oid;
        RAISE EXCEPTION 'Reassignment accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    UPDATE orders SET updated_at=clock_timestamp() WHERE order_id=oid;
    IF (SELECT event_seq FROM orders WHERE order_id=oid)<>2 THEN RAISE EXCEPTION 'False transition'; END IF;
    UPDATE orders SET status='PICKED_UP' WHERE order_id=oid;
    UPDATE orders SET status='IN_TRANSIT' WHERE order_id=oid;
    UPDATE orders SET status='DELIVERED' WHERE order_id=oid RETURNING delivered_at,event_seq INTO v_delivered,seq;
    IF v_delivered IS NULL OR seq<>5 OR (SELECT assigned_at FROM orders WHERE order_id=oid) IS DISTINCT FROM a THEN
        RAISE EXCEPTION 'Delivery contract invalid'; END IF;
    BEGIN
        UPDATE orders SET status='CANCELLED',cancellation_reason='TEST' WHERE order_id=oid;
        RAISE EXCEPTION 'Terminal transition accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    IF (SELECT count(*) FROM outbox_events WHERE aggregateid=oid::text)<>5 OR EXISTS (
        SELECT 1 FROM outbox_events WHERE aggregateid=oid::text AND
            (payload->>'event_id' IS DISTINCT FROM id::text OR
             (payload->>'event_seq')::integer IS DISTINCT FROM event_seq OR
             (payload->>'produced_at')::timestamptz IS DISTINCT FROM created_at OR
             type IS DISTINCT FROM CASE WHEN event_seq=1 THEN 'ORDER_CREATED' ELSE 'ORDER_STATUS_CHANGED' END)) THEN
        RAISE EXCEPTION 'Identity, sequence or produced_at invalid'; END IF;
    INSERT INTO orders(customer_id,merchant_id,zone_id,amount,currency,promised_at)
        VALUES (91004,m,z,20,'MAD',now()+interval '30 minutes') RETURNING order_id INTO oid;
    BEGIN
        UPDATE orders SET status='CANCELLED' WHERE order_id=oid;
        RAISE EXCEPTION 'Cancellation without reason accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    UPDATE orders SET status='CANCELLED',cancellation_reason='CUSTOMER_REQUEST' WHERE order_id=oid;
    IF (SELECT driver_id FROM orders WHERE order_id=oid) IS NOT NULL THEN RAISE EXCEPTION 'Unexpected assignment'; END IF;
    SELECT min(order_id) INTO legacy_id FROM orders WHERE legacy_order AND status='CREATED';
    IF legacy_id IS NULL THEN RAISE EXCEPTION 'Fixture lacks active legacy order'; END IF;
    UPDATE orders SET status='ASSIGNED',driver_id=d WHERE order_id=legacy_id;
    SELECT e.payload INTO v_payload FROM outbox_events e WHERE aggregateid=legacy_id::text ORDER BY event_seq DESC LIMIT 1;
    IF v_payload->>'schema_version' IS DISTINCT FROM '1' OR v_payload->>'legacy_order' IS DISTINCT FROM 'true'
        OR v_payload->>'amount' IS NOT NULL OR v_payload->>'merchant_id' IS NOT NULL THEN
        RAISE EXCEPTION 'Legacy continuation invalid'; END IF;
    RAISE NOTICE 'PASS S2.02: completeness, transition rules, legacy continuation, sequence and identity';
END $$;
ROLLBACK;
