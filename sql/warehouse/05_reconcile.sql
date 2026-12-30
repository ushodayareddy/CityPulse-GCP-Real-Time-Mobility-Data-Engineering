-- A payment ID is an upsert key. A transaction reference is a second line of defence
-- when a capture is resubmitted under another payment ID.
CREATE TEMP TABLE captures AS
SELECT p.*, row_number() OVER (
    PARTITION BY transaction_reference ORDER BY payment_time, payment_id
) AS capture_no
FROM refined.payments p
WHERE upper(payment_status) IN (SELECT unnest(captured_statuses) FROM settings);

CREATE TEMP TABLE checks AS
WITH totals AS (
    SELECT trip_id, sum(amount) FILTER (WHERE capture_no=1) AS captured_amount,
           count(*) FILTER (WHERE capture_no>1) AS duplicate_refs
    FROM captures GROUP BY trip_id
), duplicates AS (
    SELECT coalesce(field(i.j,'trip_id'),field(i.j->'payload','trip_id')) AS trip_id, count(*) AS repeated_ids
    FROM raw.rejected_events r JOIN input i USING (run_id,source,row_no)
    WHERE reason='DUPLICATE_PAYMENT' GROUP BY 1
)
SELECT trip_id, t.booking_time::DATE AS day, t.pickup_zone AS service_zone,
       t.expected_fare, coalesce(p.captured_amount,0) AS captured_amount,
       coalesce(p.duplicate_refs,0) + coalesce(d.repeated_ids,0) AS duplicate_count,
       CASE WHEN t.trip_status <> 'COMPLETED' AND coalesce(p.captured_amount,0)=0 THEN 'NOT_DUE'
            WHEN t.trip_status <> 'COMPLETED' THEN 'UNEXPECTED_CAPTURE'
            WHEN t.expected_fare=coalesce(p.captured_amount,0) THEN 'PAID'
            WHEN coalesce(p.captured_amount,0)=0 THEN 'UNPAID'
            WHEN p.captured_amount < t.expected_fare THEN 'PARTIALLY_PAID'
            ELSE 'OVERPAID' END AS payment_state,
       t.lifecycle_valid
FROM refined.trips t LEFT JOIN totals p USING (trip_id) LEFT JOIN duplicates d USING (trip_id);

CREATE TABLE IF NOT EXISTS mart.reconciliation AS FROM checks LIMIT 0;
MERGE INTO mart.reconciliation t USING checks s ON s.trip_id=t.trip_id
WHEN MATCHED AND t IS DISTINCT FROM s THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

-- One input row has at most one rejection. Cross-source mirrors are valid observations.
INSERT INTO raw.source_totals
SELECT i.run_id, i.source, count(*), count(*) FILTER (WHERE r.reason IS NULL),
       count(*) FILTER (WHERE r.reason IS NOT NULL AND r.reason NOT LIKE 'DUPLICATE%'),
       count(*) FILTER (WHERE r.reason LIKE 'DUPLICATE%'),
       coalesce(sum(try_cast(field(i.j,'amount') AS DECIMAL(18,2))) FILTER (WHERE i.source='payments'),0),
       coalesce(sum(p.amount) FILTER (WHERE r.reason IS NULL),0)
FROM input i LEFT JOIN raw.rejected_events r USING (run_id,source,row_no)
LEFT JOIN refined.payments p ON i.source='payments' AND p.payment_id=field(i.j,'payment_id')
GROUP BY i.run_id, i.source;

UPDATE raw.processing_runs SET
    status='REFINED', source_rows=s.source_rows, accepted=s.accepted, rejected=s.rejected,
    duplicates=s.duplicates + q.duplicate_refs, late=e.late, reconciled=c.paid,
    critical=r.critical + c.invalid_lifecycle + q.duplicate_refs + c.unexpected
             + greatest(0, c.mismatches - (SELECT allowed_mismatches FROM settings)),
    warnings=r.warnings + e.late + least(c.mismatches,(SELECT allowed_mismatches FROM settings)),
    latest_event_time=e.latest_event_time, source_amount=s.source_amount,
    target_amount=s.target_amount, expected_total=c.expected_total, captured_total=c.captured_total,
    unpaid=c.unpaid, partial=c.partial_count, overpaid=c.overpaid,
    orphan=r.orphan, duplicate_payments=r.duplicate_ids + q.duplicate_refs
FROM (
    SELECT sum(source_rows) source_rows, sum(accepted) accepted, sum(rejected) rejected,
           sum(duplicates) duplicates, sum(source_amount) source_amount, sum(target_amount) target_amount
    FROM raw.source_totals WHERE run_id=(SELECT run_id FROM settings)
) s CROSS JOIN (
    SELECT count(*) FILTER (WHERE severity='CRITICAL') AS critical,
           count(*) FILTER (WHERE severity='WARNING') AS warnings,
           count(*) FILTER (WHERE reason='ORPHAN_PAYMENT') AS orphan,
           count(*) FILTER (WHERE reason='DUPLICATE_PAYMENT') AS duplicate_ids
    FROM raw.rejected_events WHERE run_id=(SELECT run_id FROM settings)
) r CROSS JOIN (
    SELECT count(*) FILTER (WHERE is_late) AS late, max(event_time) AS latest_event_time
    FROM incoming_stream_events
) e CROSS JOIN (
    SELECT count(*) FILTER (WHERE payment_state='PAID') AS paid,
           count(*) FILTER (WHERE payment_state='UNPAID') AS unpaid,
           count(*) FILTER (WHERE payment_state='PARTIALLY_PAID') AS partial_count,
           count(*) FILTER (WHERE payment_state='OVERPAID') AS overpaid,
           count(*) FILTER (WHERE payment_state='UNEXPECTED_CAPTURE') AS unexpected,
           count(*) FILTER (WHERE NOT lifecycle_valid) AS invalid_lifecycle,
           count(*) FILTER (WHERE payment_state IN ('UNPAID','PARTIALLY_PAID','OVERPAID')) AS mismatches,
           coalesce(sum(expected_fare) FILTER (WHERE payment_state NOT IN ('NOT_DUE','UNEXPECTED_CAPTURE')),0)
               AS expected_total,
           coalesce(sum(captured_amount),0) AS captured_total
    FROM checks
) c CROSS JOIN (SELECT count(*) AS duplicate_refs FROM captures WHERE capture_no>1) q
WHERE run_id=(SELECT run_id FROM settings);
