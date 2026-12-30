-- Called inside one transaction only after passing the revenue gate.
MERGE INTO mart.revenue t USING (
    SELECT day, service_zone, count(*) FILTER (WHERE payment_state='PAID') AS paid_trips,
           count(*) FILTER (WHERE payment_state='UNPAID') AS unpaid_trips,
           count(*) FILTER (WHERE payment_state='PARTIALLY_PAID') AS partial_trips,
           count(*) FILTER (WHERE payment_state='OVERPAID') AS overpaid_trips,
           sum(expected_fare) AS expected_fare, sum(captured_amount) AS net_revenue,
           (SELECT run_id FROM settings) AS published_run_id
    FROM checks WHERE lifecycle_valid AND payment_state NOT IN ('NOT_DUE','UNEXPECTED_CAPTURE')
    GROUP BY day, service_zone
) s ON t.day=s.day AND t.service_zone=s.service_zone
WHEN MATCHED THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME
WHEN NOT MATCHED BY SOURCE THEN DELETE;
