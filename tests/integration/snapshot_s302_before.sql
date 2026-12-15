-- Add one representative historical rejection and snapshot the pre-016 table.
INSERT INTO invalid_events(event_id,topic,raw_payload,reason)
VALUES ('s302-historical-rejection','gps-events','{"legacy":true}','historical');
CREATE TABLE s302_expected_invalid AS SELECT * FROM invalid_events;
