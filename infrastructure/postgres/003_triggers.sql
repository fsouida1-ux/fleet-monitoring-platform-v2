
-- ============================================================
-- Canonical Transactional Outbox trigger.
-- Installed before seed data to ensure consistent events.
-- Sprint 1 - S1.01
-- ============================================================

BEGIN;

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- Remove previous trigger definitions explicitly.
DROP TRIGGER IF EXISTS trg_orders_outbox ON orders;
DROP TRIGGER IF EXISTS trg_orders_insert_outbox ON orders;
DROP TRIGGER IF EXISTS trg_orders_update_outbox ON orders;

CREATE OR REPLACE FUNCTION fn_orders_to_outbox()
RETURNS TRIGGER AS $$
DECLARE
    v_event_type VARCHAR(30);
    v_event_id VARCHAR(50);
BEGIN
    -- Ignore updates that do not change the order status.
    IF TG_OP = 'UPDATE' THEN
        IF OLD.status IS NOT DISTINCT FROM NEW.status THEN
            RETURN NEW;
        END IF;
    END IF;

    -- Preserve the V1 event naming convention.
    IF TG_OP = 'INSERT' THEN
        v_event_type := 'ORDER_CREATED';
    ELSE
        v_event_type := 'ORDER_' || NEW.status;
    END IF;

    -- Generate the identifier once, when the event is created.
    v_event_id := 'order-' || NEW.order_id || '-'
        || replace(gen_random_uuid()::text, '-', '');

    INSERT INTO outbox_events (
        aggregate_type,
        aggregate_id,
        event_type,
        payload
    )
    VALUES (
        'order',
        NEW.order_id,
        v_event_type,
        jsonb_build_object(
            'event_id', v_event_id,
            'event_type', v_event_type,
            'order_id', NEW.order_id,
            'driver_id', NEW.driver_id,
            'status', NEW.status,
            'timestamp', to_char(
                now() AT TIME ZONE 'UTC',
                'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'
            )
        )
    );

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Single trigger for both creation and status changes.
CREATE TRIGGER trg_orders_outbox
    AFTER INSERT OR UPDATE ON orders
    FOR EACH ROW
    EXECUTE FUNCTION fn_orders_to_outbox();

COMMIT;
