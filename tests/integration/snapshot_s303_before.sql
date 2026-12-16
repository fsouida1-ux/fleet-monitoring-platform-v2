-- Persistent snapshot so the pre-017 backup also contains expected rows.
CREATE TABLE s303_expected_processed AS SELECT * FROM processed_events;
