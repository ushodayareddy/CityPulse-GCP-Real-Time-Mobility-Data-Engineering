"""Mission F edge cases using isolated DuckDB tables."""
import duckdb

from warehouse.pipeline import ANALYTICS, _analytics


def test_analytics():
    with duckdb.connect() as db:
        db.execute("""
            SET TimeZone = 'UTC';
            CREATE SCHEMA refined;
            CREATE SCHEMA mart;
            CREATE TABLE refined.trips AS
            SELECT trip_id, 'V1' AS vehicle_id, 'D1' AS driver_id, 'North' AS pickup_zone,
                   'App' AS booking_channel, true AS lifecycle_valid,
                   '2026-12-30 23:56:00Z'::TIMESTAMPTZ AS booking_time,
                   start_ts::TIMESTAMPTZ AS trip_start_time, end_ts::TIMESTAMPTZ AS trip_end_time,
                   trip_status, cancellation_stage, wait_minutes, duration_minutes
            FROM (VALUES
                ('T1','2026-12-30 23:58Z','2026-12-31 00:07Z','COMPLETED',NULL,2,9),
                ('T2','2026-12-30 23:59Z','2026-12-31 00:01Z','COMPLETED',NULL,3,2),
                ('T3',NULL,NULL,'CANCELLED','ARRIVED',NULL,NULL),
                ('T4',NULL,NULL,'CANCELLED','BOOKED',NULL,NULL)
            ) t(trip_id, start_ts, end_ts, trip_status, cancellation_stage, wait_minutes, duration_minutes);
            CREATE TABLE refined.vehicles AS
            SELECT 'V1' AS vehicle_id, 'Car' AS vehicle_type, 'North' AS service_zone, true AS active_flag;
            CREATE TABLE refined.gps_events AS
            SELECT booking_time AS event_time, booking_time + INTERVAL '45 seconds' AS publish_time,
                   booking_time + INTERVAL '1 minute' AS processing_time, false AS is_late FROM refined.trips;
            CREATE TABLE refined.stream_events AS
            SELECT booking_time AS event_time, false AS is_late FROM refined.trips
            UNION ALL SELECT trip_end_time, false FROM refined.trips;
            CREATE TABLE refined.service_incidents AS
            SELECT * FROM (VALUES ('T1', 'HIGH', 5), ('T2', 'HIGH', NULL))
                AS i(trip_id, severity, resolution_minutes);
            CREATE TABLE mart.revenue AS SELECT DATE '2026-12-30' AS day, 'North' AS service_zone,
                2 AS paid_trips, 0 AS unpaid_trips, 0 AS partial_trips, 0 AS overpaid_trips,
                125 AS expected_fare, 100 AS net_revenue;
            CREATE TABLE mart.quality_scorecard AS SELECT * FROM (VALUES (1), (2)) q(started_at);
        """)
        _analytics(db)
        rows = {int(name[:2]): db.table("mart.q" + name).fetchall() for name in ANALYTICS}
        assert rows[1][0][0].strftime("%H:%M") == "23:55"
        assert rows[1][0][1:] == ("North", 4, 2, 2)
        assert rows[2] == [("North", 2.5, 5.5, 2, 2)]
        # Overlapping trips share one vehicle and span midnight.
        assert [row[4] for row in rows[3]] == [2, 7]
        assert [row[-1] for row in rows[3]] == [40, 70]
        assert [row[2:] for row in rows[4]] == [("ARRIVED", 4, 1, 25), ("BOOKED", 4, 1, 25)]
        assert rows[5][0][1:] == ("D1", 4, 2, 11)
        assert db.execute("SELECT expected_fare, net_revenue FROM mart.q06_revenue").fetchone() == (125, 100)
        assert rows[7][0][1:5] == (False, 4, 45, 60)
        assert rows[8] == [("North", "HIGH", 2, 1, 5)]
        assert rows[9][0][2:] == (4, 1, 3)
        assert rows[10] == [(2,), (1,)]
