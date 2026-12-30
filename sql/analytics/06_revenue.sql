-- Only the last successful publication can supply trusted revenue.
SELECT day, service_zone, paid_trips, unpaid_trips, partial_trips, overpaid_trips,
       expected_fare, net_revenue
FROM mart.revenue
ORDER BY 1, 2
