CREATE TEMP TABLE s305_old_alerts AS SELECT * FROM alerts;
CREATE TEMP TABLE s305_old_changes AS SELECT * FROM alert_state_changes;
CREATE TEMP TABLE s305_old_events AS SELECT * FROM processed_events;
