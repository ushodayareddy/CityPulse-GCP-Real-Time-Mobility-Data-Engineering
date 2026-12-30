-- Cohort by booking time, even if the ride starts in a later window.
SELECT time_bucket(INTERVAL '5 minutes', booking_time) AS window_start,
       pickup_zone AS service_zone,
       count(*) AS bookings,
       count(*) FILTER (WHERE lifecycle_valid AND trip_start_time IS NOT NULL) AS started_trips,
       count(*) FILTER (WHERE lifecycle_valid AND trip_status = 'COMPLETED') AS completed_trips
FROM refined.trips
GROUP BY 1, 2
ORDER BY 1, 2
