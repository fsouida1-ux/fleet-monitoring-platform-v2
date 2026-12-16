-- Run on a fresh or migrated isolated database; no fixture remains.
BEGIN;
DO $$
BEGIN
    INSERT INTO processed_events(consumer_group,event_id,event_type)
        VALUES ('s303-group-a','s303-test-identity','GPS_UPDATE');
    INSERT INTO processed_events(consumer_group,event_id,event_type)
        VALUES ('s303-group-b','s303-test-identity','GPS_UPDATE');
    BEGIN
        INSERT INTO processed_events(consumer_group,event_id,event_type)
            VALUES ('s303-group-a','s303-test-identity','GPS_UPDATE');
        RAISE EXCEPTION 'Same-group duplicate accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO processed_events(event_id,event_type)
            VALUES ('s303-no-group','GPS_UPDATE');
        RAISE EXCEPTION 'Missing group accepted';
    EXCEPTION WHEN not_null_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO processed_events(consumer_group,event_id,event_type)
            VALUES ('   ','s303-empty-group','GPS_UPDATE');
        RAISE EXCEPTION 'Blank group accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    IF (SELECT count(*) FROM processed_events WHERE event_id='s303-test-identity') <> 2 THEN
        RAISE EXCEPTION 'Independent groups not preserved';
    END IF;
    RAISE NOTICE 'PASS S3.03: unique identity per group; explicit, nonblank group required';
END $$;
ROLLBACK;
