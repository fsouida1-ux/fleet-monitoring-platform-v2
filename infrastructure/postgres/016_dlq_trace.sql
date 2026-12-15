-- S3.02: apply once, after 015, with services stopped and a backup.
-- Historical quarantines and GPS_JUMP rows keep NULL Kafka source metadata.
BEGIN;
LOCK TABLE invalid_events IN ACCESS EXCLUSIVE MODE;
ALTER TABLE invalid_events
    ADD COLUMN consumer_group text,
    ADD COLUMN source_partition integer,
    ADD COLUMN source_offset bigint,
    ADD COLUMN dlq_confirmed_at timestamptz,
    ADD CONSTRAINT invalid_events_source_complete CHECK (
        (consumer_group IS NULL AND source_partition IS NULL
         AND source_offset IS NULL AND dlq_confirmed_at IS NULL)
        OR (consumer_group IS NOT NULL AND source_partition IS NOT NULL
            AND source_partition >= 0 AND source_offset IS NOT NULL
            AND source_offset >= 0)),
    ADD CONSTRAINT invalid_events_source_unique
        UNIQUE (consumer_group, topic, source_partition, source_offset);
COMMIT;
