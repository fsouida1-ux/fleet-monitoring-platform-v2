DO $$ BEGIN
    IF EXISTS (SELECT id,alert_type,driver_id,order_id,details,created_at FROM alerts
        EXCEPT SELECT * FROM s304_before_alerts)
        OR EXISTS (SELECT * FROM s304_before_alerts EXCEPT
        SELECT id,alert_type,driver_id,order_id,details,created_at FROM alerts)
        OR EXISTS (SELECT 1 FROM alerts WHERE NOT legacy_alert OR status IS NOT NULL
            OR started_at IS NOT NULL OR resolved_at IS NOT NULL OR alert_id IS NULL)
        OR EXISTS (SELECT 1 FROM alert_state_changes) THEN
        RAISE EXCEPTION 'Historical alerts changed or fictional lifecycle created';
    END IF;
    RAISE NOTICE 'PASS S3.04 historical alerts preserved';
END $$;
