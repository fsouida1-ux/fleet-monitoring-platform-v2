-- ============================================================
-- S1.01 - PostgreSQL Outbox integration tests
-- Run against a fresh, isolated test database only.
-- ============================================================

BEGIN;

DO $$
DECLARE
    v_order_id INTEGER;
    v_count INTEGER;
BEGIN
    -- Test 1: all expected tables exist.
    SELECT COUNT(*) INTO v_count
    FROM pg_tables
    WHERE schemaname = 'public'
      AND tablename IN (
          'drivers',
          'orders',
          'outbox_events',
          'driver_positions',
          'invalid_events',
          'processed_events',
          'alerts',
          'driver_metrics',
          'delivery_metrics'
      );

    IF v_count <> 9 THEN
        RAISE EXCEPTION 'FAIL: incomplete database schema';
    END IF;

    RAISE NOTICE 'PASS 1: complete database schema';

    -- Test 2: a single active Outbox trigger exists.
    SELECT COUNT(*) INTO v_count
    FROM pg_trigger
    WHERE tgrelid = 'orders'::regclass
      AND NOT tgisinternal;

    IF v_count <> 1 OR NOT EXISTS (
        SELECT 1
        FROM pg_trigger
        WHERE tgrelid = 'orders'::regclass
          AND tgname = 'trg_orders_outbox'
          AND tgfoid = 'fn_orders_to_outbox()'::regprocedure
          AND tgenabled = 'O'
    ) THEN
        RAISE EXCEPTION 'FAIL: expected one active Outbox trigger';
    END IF;

    RAISE NOTICE 'PASS 2: unique active Outbox trigger';

    -- Test 3: seed generates exactly 12 events.
    IF (SELECT COUNT(*) FROM outbox_events) <> 12 THEN
        RAISE EXCEPTION 'FAIL: expected 12 seed events';
    END IF;

    RAISE NOTICE 'PASS 3: seed event count';

    -- Test 4: all event identifiers exist and are unique.
    SELECT COUNT(DISTINCT NULLIF(payload->>'event_id', ''))
    INTO v_count
    FROM outbox_events;

    IF v_count <> 12 THEN
        RAISE EXCEPTION 'FAIL: missing or duplicate event_id';
    END IF;

    RAISE NOTICE 'PASS 4: unique event identifiers';

    -- Test 5: payload fields are consistent.
    IF EXISTS (
        SELECT 1
        FROM outbox_events
        WHERE payload->>'event_type'
                  IS DISTINCT FROM type
           OR payload->>'order_id'
                  IS DISTINCT FROM aggregateid
           OR NULLIF(payload->>'timestamp', '') IS NULL
    ) THEN
        RAISE EXCEPTION 'FAIL: inconsistent event payload';
    END IF;

    RAISE NOTICE 'PASS 5: consistent event payloads';

    -- Test 6: creating an order generates one event.
    INSERT INTO orders (customer_id,merchant_id,zone_id,amount,currency,promised_at)
    VALUES (999001,1,1,10,'MAD',now()+interval '30 minutes')
    RETURNING order_id INTO v_order_id;

    SELECT COUNT(*) INTO v_count
    FROM outbox_events
    WHERE aggregateid = v_order_id::text;

    IF v_count <> 1 OR NOT EXISTS (
        SELECT 1
        FROM outbox_events
        WHERE aggregateid = v_order_id::text
          AND type = 'ORDER_CREATED'
    ) THEN
        RAISE EXCEPTION 'FAIL: order creation event';
    END IF;

    RAISE NOTICE 'PASS 6: order creation';

    -- Test 7: changing status generates one new event.
    UPDATE orders
    SET status = 'ASSIGNED', driver_id = 1
    WHERE order_id = v_order_id;

    SELECT COUNT(*) INTO v_count
    FROM outbox_events
    WHERE aggregateid = v_order_id::text;

    IF v_count <> 2 OR NOT EXISTS (
        SELECT 1
        FROM outbox_events
        WHERE aggregateid = v_order_id::text
          AND type = 'ORDER_STATUS_CHANGED'
    ) THEN
        RAISE EXCEPTION 'FAIL: status change event';
    END IF;

    RAISE NOTICE 'PASS 7: status change';

    -- Test 8: update without status change creates no event.
    UPDATE orders
    SET updated_at = now()
    WHERE order_id = v_order_id;

    SELECT COUNT(*) INTO v_count
    FROM outbox_events
    WHERE aggregateid = v_order_id::text;

    IF v_count <> 2 THEN
        RAISE EXCEPTION 'FAIL: unexpected Outbox event';
    END IF;

    RAISE NOTICE 'PASS 8: no event for unchanged status';
END;
$$;

-- Test 9: force an Outbox write failure.
ALTER TABLE outbox_events
ADD CONSTRAINT test_outbox_failure
CHECK (type <> 'ORDER_CREATED') NOT VALID;

DO $$
DECLARE
    v_constraint_name TEXT;
    v_order_count INTEGER;
    v_outbox_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO v_order_count FROM orders;
    SELECT COUNT(*) INTO v_outbox_count FROM outbox_events;

    BEGIN
        INSERT INTO orders (customer_id,merchant_id,zone_id,amount,currency,promised_at)
        VALUES (999002,1,1,10,'MAD',now()+interval '30 minutes');

        RAISE EXCEPTION 'FAIL: expected Outbox write failure';

    EXCEPTION
        WHEN check_violation THEN
            GET STACKED DIAGNOSTICS
                v_constraint_name = CONSTRAINT_NAME;

            IF v_constraint_name IS DISTINCT FROM
                'test_outbox_failure' THEN
                RAISE;
            END IF;

            RAISE NOTICE 'Expected Outbox failure detected';
    END;

    IF (SELECT COUNT(*) FROM orders) <> v_order_count
       OR (SELECT COUNT(*) FROM outbox_events) <> v_outbox_count
       OR EXISTS (
           SELECT 1 FROM orders WHERE customer_id = 999002
       ) THEN
        RAISE EXCEPTION 'FAIL: atomicity violation';
    END IF;

    RAISE NOTICE 'PASS 9: transaction atomicity';
END;
$$;

-- Undo test data and the temporary constraint.
ROLLBACK;

-- Test 10: verify rollback restored the initial data.
DO $$
BEGIN
    IF (SELECT COUNT(*) FROM orders) <> 4
       OR (SELECT COUNT(*) FROM outbox_events) <> 12 THEN
        RAISE EXCEPTION 'FAIL: rollback test';
    END IF;

    RAISE NOTICE 'PASS 10: transaction rollback';
END;
$$;
