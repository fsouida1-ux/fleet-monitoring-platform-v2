DO $$
BEGIN
    IF EXISTS (SELECT * FROM alerts EXCEPT SELECT * FROM s305_old_alerts)
        OR EXISTS (SELECT * FROM s305_old_alerts EXCEPT SELECT * FROM alerts)
        OR EXISTS (SELECT * FROM alert_state_changes EXCEPT SELECT * FROM s305_old_changes)
        OR EXISTS (SELECT * FROM s305_old_changes EXCEPT SELECT * FROM alert_state_changes)
        OR EXISTS (SELECT * FROM processed_events EXCEPT SELECT * FROM s305_old_events)
        OR EXISTS (SELECT * FROM s305_old_events EXCEPT SELECT * FROM processed_events)
        OR EXISTS (SELECT 1 FROM technical.pipeline_metrics) THEN
        RAISE EXCEPTION 'Migration 019 modified historical data or invented metrics';
    END IF;
    RAISE NOTICE 'PASS S3.05 historical data preserved; metrics initially empty';
END $$;
