-- Keep unmatched incidents visible. Unknown resolution time must not contribute zero minutes.
SELECT coalesce(t.pickup_zone, 'UNKNOWN') AS service_zone, i.severity,
       count(*) AS incidents, count(i.resolution_minutes) AS resolved_incidents,
       round(avg(i.resolution_minutes), 2) AS avg_resolution_minutes
FROM refined.service_incidents i
LEFT JOIN refined.trips t USING (trip_id)
GROUP BY 1, 2
ORDER BY 1, 2
