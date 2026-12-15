-- On a fresh or migrated disposable database, before starting writers.
BEGIN;
DO $$
DECLARE
    v_merchant integer; v_zone integer; v_order integer;
    v_driver integer; v_count bigint; v_payload jsonb;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='public'
        AND table_name='orders' AND column_name='amount' AND data_type='numeric'
        AND numeric_precision=12 AND numeric_scale=2) THEN
        RAISE EXCEPTION 'Incorrect amount type';
    END IF;
    IF (SELECT count(*) FROM information_schema.columns WHERE table_schema='public'
        AND table_name='orders' AND column_name IN ('promised_at','delivered_at')
        AND data_type='timestamp with time zone') <> 2 THEN
        RAISE EXCEPTION 'Incorrect business timestamps';
    END IF;
    IF EXISTS (SELECT 1 FROM orders WHERE merchant_id IS NOT NULL OR zone_id IS NOT NULL
        OR amount IS NOT NULL OR currency IS NOT NULL OR promised_at IS NOT NULL
        OR delivered_at IS NOT NULL OR cancellation_reason IS NOT NULL)
        OR EXISTS (SELECT 1 FROM drivers WHERE vehicle_type IS NOT NULL) THEN
        RAISE EXCEPTION 'Unexpected invented historical data';
    END IF;
    SELECT min(merchant_id) INTO v_merchant FROM merchants;
    SELECT min(zone_id) INTO v_zone FROM zones;
    SELECT min(driver_id) INTO v_driver FROM drivers;
    IF v_merchant IS NULL OR v_zone IS NULL OR v_driver IS NULL THEN
        RAISE EXCEPTION 'Missing reference data';
    END IF;
    RAISE NOTICE 'PASS S2.01: types, reference data and historical NULLs';

    -- Old writer remains compatible; its Outbox stays V1 until S2.02.
    INSERT INTO orders(customer_id) VALUES (999013) RETURNING order_id INTO v_order;
    SELECT payload INTO v_payload FROM outbox_events WHERE aggregateid=v_order::text;
    IF v_payload IS NULL OR v_payload->>'event_type' IS DISTINCT FROM 'ORDER_CREATED'
        OR v_payload ? 'merchant_id' OR v_payload ? 'schema_version' THEN
        RAISE EXCEPTION 'V1 writer/Outbox compatibility broken';
    END IF;
    SELECT count(*) INTO v_count FROM outbox_events;
    UPDATE orders SET merchant_id=v_merchant, zone_id=v_zone, amount=150.25,
        currency='MAD', promised_at=created_at+interval '45 minutes' WHERE order_id=v_order;
    UPDATE drivers SET vehicle_type='BIKE' WHERE driver_id=v_driver;
    IF (SELECT count(*) FROM outbox_events) <> v_count
        OR (SELECT event_seq FROM orders WHERE order_id=v_order) <> 1
        OR (SELECT payload FROM outbox_events WHERE aggregateid=v_order::text) IS DISTINCT FROM v_payload THEN
        RAISE EXCEPTION 'Non-status enrichment generated or altered an event';
    END IF;
    RAISE NOTICE 'PASS S2.01: V1 compatibility and no false event';

    BEGIN
        UPDATE orders SET currency='EUR' WHERE order_id=v_order;
        RAISE EXCEPTION 'Foreign currency accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN
        UPDATE orders SET amount=-1 WHERE order_id=v_order;
        RAISE EXCEPTION 'Negative amount accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN
        UPDATE orders SET amount='NaN'::numeric WHERE order_id=v_order;
        RAISE EXCEPTION 'NaN amount accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN
        UPDATE orders SET merchant_id=0 WHERE order_id=v_order;
        RAISE EXCEPTION 'Unknown merchant accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL; END;
    BEGIN
        UPDATE orders SET zone_id=0 WHERE order_id=v_order;
        RAISE EXCEPTION 'Unknown zone accepted';
    EXCEPTION WHEN foreign_key_violation THEN NULL; END;
    BEGIN
        UPDATE drivers SET vehicle_type=' ' WHERE driver_id=v_driver;
        RAISE EXCEPTION 'Blank vehicle type accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    BEGIN
        UPDATE orders SET cancellation_reason=' ' WHERE order_id=v_order;
        RAISE EXCEPTION 'Blank cancellation reason accepted';
    EXCEPTION WHEN check_violation THEN NULL; END;
    IF (SELECT count(*) FROM outbox_events) <> v_count THEN
        RAISE EXCEPTION 'Invalid enrichment produced an event';
    END IF;
    RAISE NOTICE 'PASS S2.01: invalid amounts, currency, references and blanks rejected';
END $$;
ROLLBACK;
