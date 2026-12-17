BEGIN;
DO $$
BEGIN
    INSERT INTO technical.pipeline_metrics(metric_name,value,tags,severity)
        VALUES ('test_available',10,'{"status":"OK"}','INFO'),
               ('test_unavailable',NULL,'{"status":"UNAVAILABLE"}','WARNING');
    IF (SELECT count(*) FROM technical.pipeline_metrics WHERE metric_name IN
        ('test_available','test_unavailable')) <> 2 THEN
        RAISE EXCEPTION 'Expected two measurements';
    END IF;
    BEGIN
        INSERT INTO technical.pipeline_metrics(metric_name,value) VALUES ('test_invalid','NaN');
        RAISE EXCEPTION 'NaN accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO technical.pipeline_metrics(metric_name,tags) VALUES ('test_invalid','[]');
        RAISE EXCEPTION 'Non-object tags accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    BEGIN
        INSERT INTO technical.pipeline_metrics(metric_name,severity) VALUES ('test_invalid','INVALID');
        RAISE EXCEPTION 'Invalid severity accepted';
    EXCEPTION WHEN check_violation THEN NULL;
    END;
    RAISE NOTICE 'PASS S3.05 metrics identity, unknown value and constraints';
END $$;
ROLLBACK;
