-- Static active fleet is a supply proxy. Vehicles may already be busy.
WITH demand AS (
    SELECT time_bucket(INTERVAL '5 minutes', booking_time) AS window_start,
           pickup_zone AS service_zone, count(*) AS bookings
    FROM refined.trips
    GROUP BY 1, 2
), supply AS (
    SELECT service_zone, count(*) AS active_vehicles
    FROM refined.vehicles
    WHERE active_flag
    GROUP BY 1
)
SELECT window_start, service_zone, bookings, coalesce(active_vehicles, 0) AS active_vehicles,
       greatest(bookings - coalesce(active_vehicles, 0), 0) AS excess_bookings
FROM demand LEFT JOIN supply USING (service_zone)
ORDER BY excess_bookings DESC, window_start, service_zone
