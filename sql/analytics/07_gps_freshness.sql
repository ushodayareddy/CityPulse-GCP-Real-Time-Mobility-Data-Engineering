-- Separate source publication delay from end-to-end processing delay.
SELECT event_time::DATE AS day, is_late, count(*) AS gps_events,
       round(avg(epoch(publish_time - event_time)), 2) AS avg_publish_lag_seconds,
       round(quantile_cont(epoch(processing_time - event_time), 0.95), 2) AS p95_processing_lag_seconds,
       max(event_time) AS latest_event_time
FROM refined.gps_events
GROUP BY 1, 2
ORDER BY 1, 2
