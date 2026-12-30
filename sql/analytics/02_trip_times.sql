-- Each average excludes missing durations. Show its sample size alongside it.
SELECT pickup_zone AS service_zone,
       round(avg(wait_minutes), 2) AS avg_wait_minutes,
       round(avg(duration_minutes) FILTER (WHERE trip_status = 'COMPLETED'), 2) AS avg_duration_minutes,
       count(wait_minutes) AS wait_samples,
       count(duration_minutes) FILTER (WHERE trip_status = 'COMPLETED') AS duration_samples
FROM refined.trips
WHERE lifecycle_valid
GROUP BY 1
ORDER BY 1
