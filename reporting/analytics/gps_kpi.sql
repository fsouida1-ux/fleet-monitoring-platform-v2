-- S6a.02 -- the BI user only reads the deduplicated marts.
SELECT recent_emitting_drivers FROM marts.v_gps_kpi;
SELECT dq_flag_value, flagged_events FROM marts.v_gps_quality_kpi ORDER BY dq_flag_value;

-- Daily counts by individual flag; an event may contribute to multiple flags.
SELECT event_date, flag, count() AS flagged_events
FROM marts.v_gps_analytics ARRAY JOIN dq_flag AS flag
GROUP BY event_date, flag
ORDER BY event_date, flag;
