-- Attribute each assignment and its completed minutes to the UTC booking day.
SELECT booking_time::DATE AS day, driver_id, count(*) AS assigned_trips,
       count(*) FILTER (WHERE trip_status = 'COMPLETED') AS completed_trips,
       round(coalesce(sum(duration_minutes) FILTER (WHERE trip_status = 'COMPLETED'), 0), 2) AS busy_minutes
FROM refined.trips
WHERE lifecycle_valid AND driver_id IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2
