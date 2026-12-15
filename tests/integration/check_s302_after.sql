BEGIN;
DO $$
BEGIN
    IF (SELECT count(*) FROM invalid_events) <> (SELECT count(*) FROM s302_expected_invalid)
        OR EXISTS (
            SELECT 1 FROM s302_expected_invalid e
            FULL JOIN invalid_events i USING (id)
            WHERE to_jsonb(e) IS DISTINCT FROM
                (to_jsonb(i) - ARRAY['consumer_group','source_partition','source_offset','dlq_confirmed_at'])
        )
        OR EXISTS (SELECT 1 FROM invalid_events WHERE consumer_group IS NOT NULL
            OR source_partition IS NOT NULL OR source_offset IS NOT NULL OR dlq_confirmed_at IS NOT NULL)
    THEN
        RAISE EXCEPTION 'Historical quarantine row changed';
    END IF;

    INSERT INTO invalid_events(topic,raw_payload,reason,consumer_group,source_partition,source_offset)
        VALUES('gps-events','{}','INVALID_JSON','g',1,99);
    BEGIN
        INSERT INTO invalid_events(topic,raw_payload,reason,consumer_group,source_partition,source_offset)
            VALUES('gps-events','{}','INVALID_JSON','g',1,99);
        RAISE EXCEPTION 'Duplicate source accepted';
    EXCEPTION WHEN unique_violation THEN NULL;
    END;
    -- Different group can independently trace the same source position.
    INSERT INTO invalid_events(topic,raw_payload,reason,consumer_group,source_partition,source_offset)
        VALUES('gps-events','{}','INVALID_JSON','g2',1,99);
    BEGIN
        INSERT INTO invalid_events(topic,raw_payload,reason,consumer_group,source_partition)
            VALUES('gps-events','{}','INVALID_JSON','g',1);
        RAISE EXCEPTION 'Partial source coordinates accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    RAISE NOTICE 'PASS S3.02: historical quarantine preserved and DLQ source identity constrained';
END $$;
ROLLBACK;
