-- S3.03: apply once after 016, with writers stopped and a verified backup.
-- V1 and V2 through S3.02 had only one business consumer using this table.
BEGIN;
LOCK TABLE processed_events IN ACCESS EXCLUSIVE MODE;
ALTER TABLE processed_events
    ADD COLUMN consumer_group text NOT NULL DEFAULT 'delivery-processing-group';
ALTER TABLE processed_events
    ALTER COLUMN consumer_group DROP DEFAULT,
    DROP CONSTRAINT processed_events_pkey,
    ADD PRIMARY KEY (consumer_group, event_id),
    ADD CONSTRAINT processed_events_group_nonblank CHECK (btrim(consumer_group) <> '');
COMMIT;
