-- Clip each UTC day to the observed five-minute window range used in Mission D.
WITH fleet AS (
    SELECT vehicle_type, service_zone, count(*) AS fleet_size
    FROM refined.vehicles
    WHERE active_flag
    GROUP BY 1, 2
), bounds AS (
    SELECT time_bucket(INTERVAL '5 minutes', min(event_time)) AS first_window,
           time_bucket(INTERVAL '5 minutes', max(event_time)) + INTERVAL '5 minutes' AS last_window
    FROM refined.stream_events WHERE NOT is_late
), intervals_by_day AS (
    SELECT t.vehicle_id, v.vehicle_type, v.service_zone, d::DATE AS day,
           greatest(t.trip_start_time, d, first_window) AS occupied_from,
           least(t.trip_end_time, d + INTERVAL '1 day', last_window) AS occupied_to
    FROM refined.trips t
    JOIN refined.vehicles v USING (vehicle_id) CROSS JOIN bounds
    CROSS JOIN LATERAL generate_series(
        date_trunc('day', t.trip_start_time),
        date_trunc('day', t.trip_end_time - INTERVAL '1 microsecond'),
        INTERVAL '1 day'
    ) AS days(d)
    WHERE v.active_flag AND t.lifecycle_valid AND t.trip_status = 'COMPLETED'
      AND t.trip_end_time > t.trip_start_time
), occupied AS (
    SELECT *, max(occupied_to) OVER (
        PARTITION BY vehicle_id, day ORDER BY occupied_from, occupied_to
        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
    ) AS previously_covered_to
    FROM intervals_by_day
), usage_by_day AS (
    SELECT day, vehicle_type, service_zone,
           sum(greatest(0, epoch(occupied_to - greatest(occupied_from, previously_covered_to)))) AS seconds_used
    FROM occupied
    GROUP BY 1, 2, 3
), observed_days AS (
    SELECT booking_time::DATE AS day FROM refined.trips
    UNION SELECT day FROM usage_by_day
), capacity AS (
    SELECT day, greatest(0,epoch(least(day::TIMESTAMPTZ + INTERVAL '1 day', last_window)
        - greatest(day::TIMESTAMPTZ, first_window))) AS observed_seconds
    FROM observed_days CROSS JOIN bounds
)
SELECT day, vehicle_type, service_zone, fleet_size,
       round(coalesce(seconds_used, 0) / 60, 2) AS busy_minutes,
       round(coalesce(seconds_used, 0) / 3600, 2) AS vehicle_hours,
       observed_seconds / 60 AS observation_minutes,
       round(100 * coalesce(seconds_used, 0) / nullif(observed_seconds * fleet_size,0), 3) AS utilisation_pct
FROM capacity CROSS JOIN fleet
LEFT JOIN usage_by_day USING (day, vehicle_type, service_zone)
ORDER BY 1, 2, 3
