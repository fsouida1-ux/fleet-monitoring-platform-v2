-- S6a.03: quality job reads the same logical projections as BI.
GRANT SELECT ON marts.v_delivery_analytics TO fleet_sync;
GRANT SELECT ON marts.v_alert_analytics TO fleet_sync;
GRANT SELECT ON marts.v_gps_analytics TO fleet_sync;
