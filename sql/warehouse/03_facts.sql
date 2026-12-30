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

CREATE TEMP TABLE ranked_gps AS
SELECT *, row_number() OVER (PARTITION BY source,event_id
                             ORDER BY reason IS NOT NULL,publish_time NULLS LAST,row_no) AS rn
FROM st_gps_events;

INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
SELECT run_id,source,row_no,event_id,coalesce(reason,'DUPLICATE_ID'),'WARNING'
FROM ranked_gps WHERE source='gps_events' AND (reason IS NOT NULL OR rn>1);

CREATE TEMP TABLE incoming_gps AS
SELECT * EXCLUDE(reason,rn) FROM ranked_gps WHERE reason IS NULL AND rn=1
QUALIFY row_number() OVER (PARTITION BY event_id ORDER BY publish_time NULLS LAST,row_no)=1;
CREATE TABLE IF NOT EXISTS refined.gps_events AS FROM incoming_gps LIMIT 0;
MERGE INTO refined.gps_events t USING incoming_gps s ON t.event_id=s.event_id
WHEN MATCHED AND ((t.publish_time IS NULL AND s.publish_time IS NOT NULL)
                  OR (s.source='processed_events' AND t.source<>'processed_events'))
    THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

-- A pending state followed by a capture is an update. Two distinct successful
-- event envelopes for one payment in this batch are a repeated capture.
CREATE TEMP TABLE ranked_payments AS
WITH counted AS (
    SELECT *, upper(payment_status) IN (SELECT unnest(captured_statuses) FROM settings) AS captured,
           NOT EXISTS (FROM refined.bookings b WHERE b.trip_id=p.trip_id) AS orphan,
           row_number() OVER (PARTITION BY source,payment_id
                              ORDER BY reason IS NOT NULL,payment_time DESC,row_no) AS rn
    FROM st_payments p
)
SELECT *, row_number() OVER (PARTITION BY source,payment_id,captured
                             ORDER BY reason IS NOT NULL,payment_time DESC,row_no) AS state_rank
FROM counted;

INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
SELECT run_id,source,row_no,payment_id,coalesce(reason,
       CASE WHEN (source='payments' AND rn>1) OR (captured AND state_rank>1)
            THEN 'DUPLICATE_PAYMENT' ELSE 'ORPHAN_PAYMENT' END),'CRITICAL'
FROM ranked_payments
WHERE reason IS NOT NULL OR orphan OR (source='payments' AND rn>1) OR (captured AND state_rank>1);

-- Keep one valid orphan per payment independently of raw replay retention.
CREATE TABLE IF NOT EXISTS raw.pending_payments AS
SELECT * EXCLUDE(reason) FROM st_payments LIMIT 0;
CREATE TEMP TABLE candidates AS
SELECT * EXCLUDE(reason,rn,captured,orphan,state_rank)
FROM ranked_payments WHERE reason IS NULL AND rn=1
UNION ALL BY NAME FROM raw.pending_payments;

CREATE TEMP TABLE latest_payments AS
FROM candidates
QUALIFY row_number() OVER (PARTITION BY payment_id
    ORDER BY payment_time DESC,(source='payments') DESC,ingested_at DESC,row_no)=1;

DELETE FROM raw.pending_payments;
INSERT INTO raw.pending_payments
FROM latest_payments ANTI JOIN refined.bookings USING (trip_id);
CREATE TEMP TABLE incoming_payments AS
FROM latest_payments SEMI JOIN refined.bookings USING (trip_id);

CREATE TABLE IF NOT EXISTS refined.payments AS FROM incoming_payments LIMIT 0;
MERGE INTO refined.payments t USING incoming_payments s ON t.payment_id=s.payment_id
WHEN MATCHED AND (s.payment_time>t.payment_time OR
                  (s.payment_time=t.payment_time AND (s.source='payments' OR t.source<>'payments')))
    THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;
