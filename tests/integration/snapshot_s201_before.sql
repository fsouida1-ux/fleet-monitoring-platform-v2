-- Run in the SAME psql session as migration 013 and the comparison script.
SET TIME ZONE 'UTC';
CREATE TEMP TABLE s201_orders_before AS SELECT to_jsonb(o) AS row_data FROM orders o;
CREATE TEMP TABLE s201_drivers_before AS SELECT to_jsonb(d) AS row_data FROM drivers d;
CREATE TEMP TABLE s201_outbox_before AS SELECT to_jsonb(e) AS row_data FROM outbox_events e;
CREATE TEMP TABLE s201_processed_before AS SELECT to_jsonb(p) AS row_data FROM processed_events p;
