DO $$
BEGIN
    IF (SELECT count(*) FROM processed_events) <> (SELECT count(*) FROM s303_expected_processed)
       OR EXISTS (
           SELECT 1 FROM s303_expected_processed e
           FULL JOIN processed_events p USING (event_id)
           WHERE p.consumer_group IS DISTINCT FROM 'delivery-processing-group'
              OR to_jsonb(e) IS DISTINCT FROM (to_jsonb(p) - 'consumer_group')
       ) THEN
        RAISE EXCEPTION 'Historical processed events changed or assigned to wrong group';
    END IF;
    RAISE NOTICE 'PASS S3.03: historical identities, timestamps and types preserved';
END $$;
