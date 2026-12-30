-- Stream and batch can report the same business fact. Collapse mirrors before MERGE.
CREATE TEMP TABLE st_gps_events AS
WITH gps AS (
    SELECT *, field(j,'event_id') AS event_id, try_cast(field(j,'event_time') AS TIMESTAMPTZ) AS event_time,
           NULL::TIMESTAMPTZ AS publish_time, ingested_at AS processing_time, NULL::BOOLEAN AS is_late
    FROM input WHERE source='gps_events'
    UNION ALL
    SELECT run_id, source, row_no, ingested_at, payload, event_id, event_time, publish_time, processing_time, is_late
    FROM incoming_stream_events WHERE event_type='GPS'
)
SELECT * EXCLUDE(j), field(j,'trip_id') AS trip_id, field(j,'vehicle_id') AS vehicle_id,
       try_cast(field(j,'latitude') AS DOUBLE) AS latitude, try_cast(field(j,'longitude') AS DOUBLE) AS longitude,
       try_cast(field(j,'speed_kmph') AS DOUBLE) AS speed_kmph, try_cast(field(j,'heading') AS DOUBLE) AS heading,
       field(j,'device_id') AS device_id,
       CASE WHEN j IS NULL THEN 'MALFORMED_JSON'
            WHEN NOT valid_id(event_id,'EVT') THEN 'INVALID_EVENT_ID'
            WHEN event_time IS NULL THEN 'INVALID_EVENT_TIME'
            ELSE gps_error(j) END AS reason
FROM gps;

CREATE TEMP TABLE st_payments AS
WITH payments AS (
    SELECT * FROM input WHERE source='payments'
    UNION ALL
    SELECT run_id, source, row_no, ingested_at, payload
    FROM incoming_stream_events WHERE event_type='PAYMENT'
)
SELECT * EXCLUDE(j), field(j,'payment_id') AS payment_id, field(j,'trip_id') AS trip_id,
       try_cast(field(j,'payment_time') AS TIMESTAMPTZ) AS payment_time,
       money(field(j,'amount')) AS amount, field(j,'payment_status') AS payment_status,
       field(j,'payment_method') AS payment_method, field(j,'transaction_reference') AS transaction_reference,
       payment_error(j) AS reason
FROM payments;
