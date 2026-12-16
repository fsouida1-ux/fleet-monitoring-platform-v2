DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema='public' AND table_name='processed_events' AND column_name='consumer_group'
    ) OR EXISTS (SELECT * FROM processed_events EXCEPT SELECT * FROM s303_expected_processed)
      OR EXISTS (SELECT * FROM s303_expected_processed EXCEPT SELECT * FROM processed_events) THEN
        RAISE EXCEPTION 'Restored database is not the pre-017 snapshot';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid='processed_events'::regclass AND contype='p'
          AND pg_get_constraintdef(oid)='PRIMARY KEY (event_id)'
    ) THEN
        RAISE EXCEPTION 'Original primary key not restored';
    END IF;
    RAISE NOTICE 'PASS S3.03: pre-017 data and primary key restored';
END $$;
