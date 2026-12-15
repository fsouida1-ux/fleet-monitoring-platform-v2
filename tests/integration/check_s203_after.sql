DO $$ BEGIN
    IF (SELECT count(*) FROM driver_positions) <> (SELECT count(*) FROM s203_before_positions)
       OR EXISTS (SELECT 1 FROM s203_before_positions b LEFT JOIN driver_positions p USING(id)
          WHERE p.id IS NULL OR (to_jsonb(p)-ARRAY['event_id','schema_version','gps_accuracy_m',
              'produced_at','received_at','unknown_driver']) IS DISTINCT FROM to_jsonb(b)
          OR p.event_id IS NOT NULL OR p.schema_version<>1 OR p.gps_accuracy_m IS NOT NULL
          OR p.produced_at IS NOT NULL OR p.received_at IS NOT NULL OR p.unknown_driver IS NOT NULL)
       OR EXISTS (SELECT * FROM alerts EXCEPT SELECT * FROM s203_before_alerts)
       OR EXISTS (SELECT * FROM s203_before_alerts EXCEPT SELECT * FROM alerts)
       OR EXISTS (SELECT * FROM driver_metrics EXCEPT SELECT * FROM s203_before_metrics)
       OR EXISTS (SELECT * FROM s203_before_metrics EXCEPT SELECT * FROM driver_metrics)
       OR EXISTS (SELECT * FROM processed_events EXCEPT SELECT * FROM s203_before_processed)
       OR EXISTS (SELECT * FROM s203_before_processed EXCEPT SELECT * FROM processed_events) THEN
        RAISE EXCEPTION 'Historical GPS facts changed';
    END IF;
    IF (SELECT count(*) FROM driver_positions_current) <> 2 OR NOT EXISTS (
        SELECT 1 FROM driver_positions_current WHERE driver_id=1 AND event_time='2026-01-01T10:00:01Z'
            AND speed=42 AND event_id IS NULL AND gps_accuracy_m IS NULL) THEN
        RAISE EXCEPTION 'Incorrect current position backfill';
    END IF;
    RAISE NOTICE 'PASS S2.03: historical GPS facts and latest accepted positions preserved';
END $$;
