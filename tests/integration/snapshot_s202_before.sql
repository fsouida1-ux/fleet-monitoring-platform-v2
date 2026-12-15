SET TIME ZONE 'UTC';
-- Disposable fixture only. Compare all original facts except the approved status mapping.
CREATE TEMP TABLE s202_before_orders AS SELECT * FROM orders;
CREATE TEMP TABLE s202_before_outbox AS SELECT * FROM outbox_events;
CREATE TEMP TABLE s202_before_processed AS SELECT * FROM processed_events;
