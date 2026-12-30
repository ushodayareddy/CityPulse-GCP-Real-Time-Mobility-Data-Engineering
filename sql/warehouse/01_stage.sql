CREATE TEMP TABLE input AS
SELECT run_id, source, row_no, ingested_at, try_cast(body AS JSON) AS j
FROM raw.arrivals WHERE run_id = (SELECT run_id FROM settings)
  AND NOT (source='stream_events' AND (SELECT use_processed FROM settings));

CREATE TEMP MACRO field(obj, k) AS nullif(trim(json_extract_string(obj, k)), '');
CREATE TEMP MACRO money(v) AS
    CASE WHEN regexp_full_match(v, '[0-9]+([.][0-9]{1,2})?') THEN try_cast(v AS DECIMAL(18,2)) END;
CREATE TEMP MACRO valid_id(v, prefix) AS coalesce(regexp_full_match(v, prefix || '[0-9]+'), false);
CREATE TEMP MACRO known_status(v) AS coalesce(v IN
    ('BOOKED','DRIVER_ASSIGNED','ARRIVED','STARTED','COMPLETED','CANCELLED'), false);

CREATE TEMP TABLE st_vehicles AS
SELECT *, CASE WHEN NOT valid_id(vehicle_id, 'VEH') THEN 'INVALID_VEHICLE_ID'
               WHEN active_flag IS NULL OR capacity IS NULL OR capacity <= 0 OR service_zone IS NULL
                    OR vehicle_type IS NULL THEN 'INVALID_VEHICLE' END AS reason
FROM (
    SELECT * EXCLUDE(j), field(j,'vehicle_id') AS vehicle_id, field(j,'vehicle_type') AS vehicle_type,
           try_cast(field(j,'capacity') AS INT) AS capacity, field(j,'service_zone') AS service_zone,
           try_cast(field(j,'active_flag') AS BOOLEAN) AS active_flag
    FROM input WHERE source='vehicles'
);

CREATE TEMP TABLE st_drivers AS
SELECT *, CASE WHEN NOT valid_id(driver_id, 'DRV') THEN 'INVALID_DRIVER_ID'
               WHEN active_flag IS NULL OR home_zone IS NULL OR driver_type IS NULL THEN 'INVALID_DRIVER' END AS reason
FROM (
    SELECT * EXCLUDE(j), field(j,'driver_id') AS driver_id, field(j,'driver_type') AS driver_type,
           field(j,'home_zone') AS home_zone, try_cast(field(j,'active_flag') AS BOOLEAN) AS active_flag
    FROM input WHERE source='drivers'
);

CREATE TEMP TABLE st_bookings AS
SELECT * EXCLUDE(bad_time),
       CASE WHEN NOT valid_id(trip_id,'TRIP') OR booking_id IS NULL OR NOT valid_id(rider_id,'RID')
                 OR (driver_id IS NOT NULL AND NOT valid_id(driver_id,'DRV'))
                 OR (vehicle_id IS NOT NULL AND NOT valid_id(vehicle_id,'VEH')) THEN 'INVALID_TRIP_IDENTIFIERS'
            WHEN NOT known_status(trip_status) OR pickup_zone IS NULL OR drop_zone IS NULL
                 OR booking_channel IS NULL THEN 'INVALID_TRIP'
            WHEN expected_fare IS NULL THEN 'INVALID_FARE'
            WHEN booking_time IS NULL OR bad_time OR trip_start_time < booking_time
                 OR trip_end_time < coalesce(trip_start_time,booking_time) THEN 'INVALID_TRIP_TIME'
       END AS reason
FROM (
    SELECT * EXCLUDE(j), field(j,'trip_id') AS trip_id, field(j,'booking_id') AS booking_id,
           field(j,'rider_id') AS rider_id, field(j,'driver_id') AS driver_id, field(j,'vehicle_id') AS vehicle_id,
           field(j,'pickup_zone') AS pickup_zone, field(j,'drop_zone') AS drop_zone,
           try_cast(field(j,'booking_time') AS TIMESTAMPTZ) AS booking_time,
           try_cast(field(j,'trip_start_time') AS TIMESTAMPTZ) AS trip_start_time,
           try_cast(field(j,'trip_end_time') AS TIMESTAMPTZ) AS trip_end_time,
           (field(j,'trip_start_time') IS NOT NULL AND trip_start_time IS NULL) OR
           (field(j,'trip_end_time') IS NOT NULL AND trip_end_time IS NULL) AS bad_time,
           field(j,'trip_status') AS trip_status, field(j,'booking_channel') AS booking_channel,
           money(field(j,'expected_fare')) AS expected_fare
    FROM input WHERE source='trips'
);

CREATE TEMP TABLE st_service_incidents AS
SELECT *, CASE WHEN incident_id IS NULL OR NOT valid_id(trip_id,'TRIP') THEN 'INVALID_INCIDENT_ID'
               WHEN incident_time IS NULL OR (resolution_time IS NOT NULL AND
                   (resolution_minutes IS NULL OR resolution_minutes < 0 OR NOT isfinite(resolution_minutes)))
                   THEN 'INVALID_INCIDENT_TIME' END AS reason
FROM (
    SELECT * EXCLUDE(j), field(j,'incident_id') AS incident_id, field(j,'trip_id') AS trip_id,
           try_cast(field(j,'incident_time') AS TIMESTAMPTZ) AS incident_time,
           field(j,'incident_type') AS incident_type, field(j,'severity') AS severity,
           field(j,'resolution_status') AS resolution_status, field(j,'resolution_time') AS resolution_time,
           CASE (SELECT resolution_unit FROM settings)
               WHEN 'timestamp' THEN epoch(try_cast(resolution_time AS TIMESTAMPTZ) - incident_time)/60
               WHEN 'seconds' THEN try_cast(resolution_time AS DOUBLE)/60
               WHEN 'minutes' THEN try_cast(resolution_time AS DOUBLE)
           END AS resolution_minutes
    FROM input WHERE source='service_incidents'
);

CREATE TEMP TABLE ranked_vehicles AS
SELECT *, row_number() OVER (PARTITION BY vehicle_id ORDER BY reason IS NOT NULL, row_no) AS rn
FROM st_vehicles;

INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
SELECT run_id,source,row_no,vehicle_id,coalesce(reason,'DUPLICATE_ID'),
       'WARNING'
FROM ranked_vehicles WHERE reason IS NOT NULL OR rn>1;

CREATE TEMP TABLE incoming_vehicles AS
SELECT * EXCLUDE(reason,rn) FROM ranked_vehicles WHERE reason IS NULL AND rn=1;
CREATE TABLE IF NOT EXISTS refined.vehicles AS FROM incoming_vehicles LIMIT 0;
MERGE INTO refined.vehicles t USING incoming_vehicles s ON t.vehicle_id=s.vehicle_id
WHEN MATCHED THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

CREATE TEMP TABLE ranked_drivers AS
SELECT *, row_number() OVER (PARTITION BY driver_id ORDER BY reason IS NOT NULL, row_no) AS rn
FROM st_drivers;

INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
SELECT run_id,source,row_no,driver_id,coalesce(reason,'DUPLICATE_ID'),
       'WARNING'
FROM ranked_drivers WHERE reason IS NOT NULL OR rn>1;

CREATE TEMP TABLE incoming_drivers AS
SELECT * EXCLUDE(reason,rn) FROM ranked_drivers WHERE reason IS NULL AND rn=1;
CREATE TABLE IF NOT EXISTS refined.drivers AS FROM incoming_drivers LIMIT 0;
MERGE INTO refined.drivers t USING incoming_drivers s ON t.driver_id=s.driver_id
WHEN MATCHED THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

CREATE TEMP TABLE ranked_service_incidents AS
SELECT *, row_number() OVER (PARTITION BY incident_id ORDER BY reason IS NOT NULL, row_no) AS rn
FROM st_service_incidents;

INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
SELECT run_id,source,row_no,incident_id,coalesce(reason,'DUPLICATE_ID'),
       'WARNING'
FROM ranked_service_incidents WHERE reason IS NOT NULL OR rn>1;

CREATE TEMP TABLE incoming_service_incidents AS
SELECT * EXCLUDE(reason,rn) FROM ranked_service_incidents WHERE reason IS NULL AND rn=1;
CREATE TABLE IF NOT EXISTS refined.service_incidents AS FROM incoming_service_incidents LIMIT 0;
MERGE INTO refined.service_incidents t USING incoming_service_incidents s ON t.incident_id=s.incident_id
WHEN MATCHED THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;

CREATE TEMP TABLE ranked_bookings AS
SELECT *, row_number() OVER (PARTITION BY trip_id ORDER BY reason IS NOT NULL, row_no) AS rn, count(DISTINCT (booking_id,rider_id,driver_id,vehicle_id,pickup_zone,drop_zone,
           booking_time,trip_start_time,trip_end_time,trip_status,expected_fare,booking_channel))
           FILTER (WHERE reason IS NULL) OVER (PARTITION BY trip_id) AS variants
FROM st_bookings;

INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
SELECT run_id,source,row_no,trip_id,coalesce(reason,'DUPLICATE_ID'),
       CASE WHEN reason IS NOT NULL OR variants>1 THEN 'CRITICAL' ELSE 'WARNING' END
FROM ranked_bookings WHERE reason IS NOT NULL OR rn>1;

CREATE TEMP TABLE incoming_bookings AS
SELECT * EXCLUDE(reason,rn,variants) FROM ranked_bookings WHERE reason IS NULL AND rn=1 AND variants=1;
CREATE TABLE IF NOT EXISTS refined.bookings AS FROM incoming_bookings LIMIT 0;
MERGE INTO refined.bookings t USING incoming_bookings s ON t.trip_id=s.trip_id
WHEN MATCHED AND coalesce(s.trip_end_time,s.trip_start_time,s.booking_time)
                    >= coalesce(t.trip_end_time,t.trip_start_time,t.booking_time) THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;
