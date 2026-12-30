-- Shared validators are used both for standalone sources and stream payloads.
CREATE TEMP MACRO gps_error(g) AS
    CASE WHEN NOT valid_id(field(g,'trip_id'),'TRIP') OR NOT valid_id(field(g,'vehicle_id'),'VEH')
              THEN 'INVALID_GPS_IDENTIFIERS'
         WHEN NOT coalesce(try_cast(field(g,'latitude') AS DOUBLE) BETWEEN -90 AND 90
              AND try_cast(field(g,'longitude') AS DOUBLE) BETWEEN -180 AND 180, false)
              THEN 'INVALID_COORDINATES'
         WHEN NOT coalesce(try_cast(field(g,'speed_kmph') AS DOUBLE) BETWEEN 0 AND 250 AND
                           isfinite(try_cast(field(g,'speed_kmph') AS DOUBLE)), false) THEN 'INVALID_SPEED'
    END;
CREATE TEMP MACRO payment_error(p) AS
    CASE WHEN NOT valid_id(field(p,'payment_id'),'PAY') OR NOT valid_id(field(p,'trip_id'),'TRIP')
                   OR field(p,'transaction_reference') IS NULL THEN 'INVALID_PAYMENT_IDENTIFIERS'
         WHEN money(field(p,'amount')) IS NULL THEN 'INVALID_AMOUNT'
         WHEN try_cast(field(p,'payment_time') AS TIMESTAMPTZ) IS NULL THEN 'INVALID_PAYMENT_TIME'
         WHEN field(p,'payment_status') IS NULL THEN 'MISSING_PAYMENT_STATUS'
    END;

CREATE TEMP TABLE st_stream_events AS
SELECT * EXCLUDE (j),
       publish_time > time_bucket(INTERVAL '5 minutes',event_time) + INTERVAL '5 minutes'
                      + (SELECT lateness_seconds FROM settings) * INTERVAL '1 second' AS is_late,
       CASE WHEN j IS NULL OR json_type(j)<>'OBJECT' THEN 'MALFORMED_JSON'
            WHEN NOT valid_id(event_id,'EVT') THEN 'INVALID_EVENT_ID'
            WHEN schema_version IS DISTINCT FROM '1.0' OR json_type(j,'schema_version') <> 'VARCHAR'
                 THEN 'UNSUPPORTED_SCHEMA'
            WHEN event_time IS NULL OR publish_time IS NULL OR processing_time IS NULL
                 OR publish_time < event_time THEN 'INVALID_EVENT_TIME'
            WHEN event_type='GPS' THEN gps_error(payload)
            WHEN event_type='PAYMENT' THEN payment_error(payload)
            WHEN event_type='TRIP_STATUS' THEN
                CASE WHEN NOT valid_id(trip_id,'TRIP') OR NOT known_status(trip_status)
                     THEN 'INVALID_STATUS_EVENT' END
            ELSE 'UNKNOWN_EVENT_TYPE' END AS reason
FROM (
    SELECT *, field(j,'event_id') AS event_id, field(j,'event_type') AS event_type,
           try_cast(field(j,'event_time') AS TIMESTAMPTZ) AS event_time,
           try_cast(field(j,'publish_time') AS TIMESTAMPTZ) AS publish_time,
           CASE WHEN field(j,'processing_time') IS NULL THEN ingested_at
                ELSE try_cast(field(j,'processing_time') AS TIMESTAMPTZ) END AS processing_time,
           field(j,'schema_version') AS schema_version,
           CASE WHEN event_type='PAYMENT' AND field(j->'payload','payment_time') IS NULL
                THEN json_merge_patch(j->'payload', json_object('payment_time',field(j,'event_time')))
                ELSE j->'payload' END AS payload,
           coalesce(try_cast(field(payload,'source_sequence') AS INTEGER),0) AS source_sequence,
           field(payload,'trip_id') AS trip_id, field(payload,'trip_status') AS trip_status
    FROM input WHERE source IN ('stream_events','processed_events')
);

CREATE TEMP TABLE ranked_stream_events AS
SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY reason IS NOT NULL, row_no) AS rn
FROM st_stream_events;

INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
SELECT run_id,source,row_no,event_id,coalesce(reason,'DUPLICATE_ID'),
       CASE WHEN reason IS NOT NULL AND event_type IN ('TRIP_STATUS','PAYMENT')
            THEN 'CRITICAL' ELSE 'WARNING' END
FROM ranked_stream_events WHERE reason IS NOT NULL OR rn>1;

CREATE TEMP TABLE incoming_stream_events AS
SELECT * EXCLUDE(reason,rn) FROM ranked_stream_events WHERE reason IS NULL AND rn=1;
CREATE TABLE IF NOT EXISTS refined.stream_events AS FROM incoming_stream_events LIMIT 0;
MERGE INTO refined.stream_events t USING incoming_stream_events s ON t.event_id=s.event_id
WHEN MATCHED AND s.source='processed_events' AND t.source<>'processed_events' THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;
