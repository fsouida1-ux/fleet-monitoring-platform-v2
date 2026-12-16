BEGIN;
ALTER TABLE alerts
    ADD COLUMN alert_id uuid UNIQUE,
    ADD COLUMN legacy_alert boolean NOT NULL DEFAULT true,
    ADD COLUMN status text,
    ADD COLUMN started_at timestamptz,
    ADD COLUMN last_seen_at timestamptz,
    ADD COLUMN resolved_at timestamptz,
    ADD COLUMN reason text,
    ADD COLUMN evidence_count integer,
    ADD COLUMN last_event_id varchar(50),
    ADD COLUMN normal_streak integer;

-- Preserve all historical columns; only identify old rows, never invent transitions.
UPDATE alerts SET alert_id = md5('legacy-alert:' || id::text)::uuid;
ALTER TABLE alerts ALTER COLUMN alert_id SET NOT NULL,
    ALTER COLUMN legacy_alert SET DEFAULT false,
    ADD CONSTRAINT alerts_lifecycle_check CHECK (
        (legacy_alert AND status IS NULL AND started_at IS NULL
            AND last_seen_at IS NULL AND resolved_at IS NULL AND reason IS NULL
            AND evidence_count IS NULL AND last_event_id IS NULL AND normal_streak IS NULL)
        OR
        (NOT legacy_alert AND status IS NOT NULL AND status IN ('ACTIVE','RESOLVED')
            AND started_at IS NOT NULL AND last_seen_at IS NOT NULL
            AND last_seen_at >= started_at AND reason IS NOT NULL
            AND evidence_count IS NOT NULL AND evidence_count >= 1
            AND normal_streak IS NOT NULL AND normal_streak BETWEEN 0 AND 2
            AND ((status='ACTIVE' AND resolved_at IS NULL)
                 OR (status='RESOLVED' AND resolved_at IS NOT NULL AND resolved_at >= last_seen_at))
            AND ((alert_type IN ('DRIVER_INACTIVE','ANOMALOUS_SPEED')
                    AND driver_id IS NOT NULL AND order_id IS NULL)
                 OR (alert_type='DELIVERY_DELAY' AND order_id IS NOT NULL)))
    );

CREATE UNIQUE INDEX alerts_active_driver_idx ON alerts(alert_type,driver_id)
    WHERE status='ACTIVE' AND alert_type IN ('DRIVER_INACTIVE','ANOMALOUS_SPEED');
CREATE UNIQUE INDEX alerts_active_order_idx ON alerts(alert_type,order_id)
    WHERE status='ACTIVE' AND alert_type='DELIVERY_DELAY';

CREATE TABLE alert_state_changes (
    change_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    alert_id uuid NOT NULL REFERENCES alerts(alert_id),
    status text NOT NULL CHECK (status IN ('ACTIVE','RESOLVED')),
    changed_at timestamptz NOT NULL,
    reason text NOT NULL,
    UNIQUE(alert_id,status)
);
COMMIT;
