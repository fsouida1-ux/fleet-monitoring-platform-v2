-- Only on the disposable historical migration fixture, before backup.
INSERT INTO driver_positions(driver_id,latitude,longitude,speed,recorded_at) VALUES
    (1,33.500000,-7.500000,40,'2026-01-01T10:00:00Z'),
    (1,33.500010,-7.500000,42,'2026-01-01T10:00:01Z'),
    (2,33.500000,-7.500000,50,'2026-01-01T10:00:00Z');
INSERT INTO alerts(alert_type,driver_id,details) VALUES ('ANOMALOUS_SPEED',1,'{}');
INSERT INTO driver_metrics(driver_id,window_start,window_end,gps_events_count,avg_speed)
VALUES (1,'2026-01-01T10:00:00Z','2026-01-01T10:01:00Z',2,41);
