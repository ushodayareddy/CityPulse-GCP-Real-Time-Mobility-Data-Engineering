-- Stage rates share the channel/zone booking denominator. Only sum cancellations across stages.
WITH totals AS (
    SELECT booking_channel, pickup_zone, count(*) AS bookings
    FROM refined.trips
    WHERE lifecycle_valid
    GROUP BY 1, 2
), cancelled AS (
    SELECT booking_channel, pickup_zone, coalesce(cancellation_stage, 'UNKNOWN') AS cancellation_stage,
           count(*) AS cancellations
    FROM refined.trips
    WHERE lifecycle_valid AND trip_status = 'CANCELLED'
    GROUP BY 1, 2, 3
)
SELECT booking_channel, pickup_zone AS service_zone, cancellation_stage, bookings,
       coalesce(cancellations, 0) AS cancellations,
       round(100.0 * coalesce(cancellations, 0) / bookings, 2) AS cancellation_rate_pct
FROM totals LEFT JOIN cancelled USING (booking_channel, pickup_zone)
ORDER BY 1, 2, 3
