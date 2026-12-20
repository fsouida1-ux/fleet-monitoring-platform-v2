-- S6a.01 -- query examples for the BI account (marts only).
-- For filters use the fact-grain analytics views, never average per-zone rates.
SELECT * FROM marts.v_delivery_kpi;

-- Geographic performance (current dimensions; unknown key 0 is explicit).
SELECT zone_dim_id, zone_name, count() AS orders,
       sum(is_delivered) AS delivered,
       sum(is_late) AS late_deliveries,
       toFloat64(sum(is_on_time)) / nullIf(sum(is_eligible), 0) AS on_time_rate,
       avgOrNull(delivery_minutes) AS avg_delivery_minutes
FROM marts.v_delivery_analytics
GROUP BY zone_dim_id, zone_name
ORDER BY zone_dim_id;

-- Driver performance (recent emitters are qualified separately in S6a.02).
SELECT driver_dim_id, driver_name, sum(is_delivered) AS delivered
FROM marts.v_delivery_analytics
GROUP BY driver_dim_id, driver_name
ORDER BY driver_dim_id;

SELECT * FROM marts.v_alert_kpi ORDER BY alert_type, status;
