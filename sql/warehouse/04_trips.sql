-- Use the entire deduplicated history for late corrections, independent of delivery order.
CREATE OR REPLACE VIEW refined.trip_history AS
WITH ranked AS (
    SELECT trip_id, event_time, source_sequence, event_id, trip_status, run_id,
           list_position(['BOOKED','DRIVER_ASSIGNED','ARRIVED','STARTED','COMPLETED','CANCELLED'],
                         trip_status) AS stage
    FROM refined.stream_events WHERE event_type='TRIP_STATUS'
)
SELECT *, lag(trip_status) OVER timeline AS previous_status, lag(stage) OVER timeline AS previous_stage,
       row_number() OVER (PARTITION BY trip_id ORDER BY event_time DESC, source_sequence DESC, event_id DESC) AS latest
FROM ranked
WINDOW timeline AS (PARTITION BY trip_id ORDER BY event_time, source_sequence, event_id);

CREATE TEMP TABLE trip_updates AS
WITH lifecycle AS (
    SELECT trip_id, max(event_time) AS last_event_time,
           max(trip_status) FILTER (WHERE latest=1) AS final_status,
           min(event_time) FILTER (WHERE trip_status='STARTED') AS started,
           max(event_time) FILTER (WHERE trip_status='COMPLETED') AS completed,
           max(previous_status) FILTER (WHERE trip_status='CANCELLED' AND latest=1) AS cancellation_stage,
           bool_or(CASE WHEN previous_stage IS NULL THEN stage <> 1
                        WHEN stage=6 THEN previous_stage NOT BETWEEN 1 AND 3
                        ELSE stage <> previous_stage + 1 END)
               AS invalid_order
    FROM refined.trip_history GROUP BY trip_id
), combined AS (
    SELECT b.* EXCLUDE (trip_status, trip_start_time, trip_end_time),
           coalesce(l.final_status,b.trip_status) AS trip_status, l.last_event_time, l.cancellation_stage,
           coalesce(l.started,b.trip_start_time) AS trip_start_time,
           coalesce(l.completed,b.trip_end_time) AS trip_end_time,
           coalesce(l.invalid_order,false) AS invalid_order
    FROM refined.bookings b LEFT JOIN lifecycle l USING (trip_id)
)
SELECT * EXCLUDE(invalid_order),
       NOT (invalid_order OR coalesce(trip_start_time < booking_time,false)
            OR (trip_status='COMPLETED' AND (trip_start_time IS NULL OR trip_end_time IS NULL
                                             OR trip_end_time < trip_start_time))) AS lifecycle_valid,
       epoch(trip_start_time - booking_time)/60 AS wait_minutes,
       CASE WHEN trip_status='COMPLETED' THEN epoch(trip_end_time - trip_start_time)/60 END AS duration_minutes
FROM combined;

CREATE TABLE IF NOT EXISTS refined.trips AS FROM trip_updates LIMIT 0;
MERGE INTO refined.trips t USING trip_updates s ON t.trip_id=s.trip_id
WHEN MATCHED AND (t IS DISTINCT FROM s) THEN UPDATE BY NAME
WHEN NOT MATCHED THEN INSERT BY NAME;
