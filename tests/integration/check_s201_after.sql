-- Exact multiset equality of all original fields, including Outbox payloads,
-- UUIDs, sequence numbers, flags and timestamps. Temp snapshots survive COMMIT.
DO $$
DECLARE r record; changed boolean;
BEGIN
    FOR r IN SELECT * FROM (VALUES
        ('orders', 's201_orders_before', ARRAY['merchant_id','zone_id','amount','currency','promised_at','delivered_at','cancellation_reason']),
        ('drivers', 's201_drivers_before', ARRAY['vehicle_type']),
        ('outbox_events', 's201_outbox_before', ARRAY[]::text[]),
        ('processed_events', 's201_processed_before', ARRAY[]::text[])
    ) AS t(table_name, snapshot_name, new_fields)
    LOOP
        EXECUTE format(
            'SELECT EXISTS ((SELECT to_jsonb(t) - $1 FROM public.%I t EXCEPT ALL SELECT row_data FROM pg_temp.%I) UNION ALL (SELECT row_data FROM pg_temp.%I EXCEPT ALL SELECT to_jsonb(t) - $1 FROM public.%I t))',
            r.table_name, r.snapshot_name, r.snapshot_name, r.table_name)
        INTO changed USING r.new_fields;
        IF changed THEN RAISE EXCEPTION 'Historical rows changed: %', r.table_name; END IF;
    END LOOP;
    RAISE NOTICE 'PASS S2.01: all original orders, drivers, Outbox and processed rows unchanged';
END $$;
