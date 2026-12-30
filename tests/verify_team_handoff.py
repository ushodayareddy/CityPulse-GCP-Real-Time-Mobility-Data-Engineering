"""Compare a completed warehouse run with the team's independent Day 09 references."""
import argparse
import hashlib
import json
from decimal import Decimal
from pathlib import Path

import duckdb

from warehouse.pipeline import ANALYTICS


def verify(db_path, source, reference_dir, lifecycle):
    manifest = json.loads((reference_dir / "citypulse_source_manifest.json").read_text())["datasets"]
    ref = json.loads((reference_dir / "citypulse_financial_reference.json").read_text())
    names = {"trips.csv", "drivers.csv", "vehicles.csv", "payments.csv", "service_incidents.csv",
             "stream_events.json", "gps_events.json"}
    if set(manifest) != names:
        raise ValueError("Expected exactly the seven agreed sources")
    for name, spec in sorted(manifest.items()):
        with (source / name).open("rb") as handle:
            if hashlib.file_digest(handle, "sha256").hexdigest() != spec["sha256"]:
                raise ValueError(f"{name} checksum differs from the team manifest")
    print("PASS  All seven source checksums match the team manifest.")

    def check(metric, actual, expected):
        if actual != expected:
            raise ValueError(f"{metric}: received {actual}, expected {expected}")
        print(f"PASS  {metric:<42} {actual}")

    with duckdb.connect(str(db_path), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        def scalar(sql):
            return con.execute(sql).fetchall()[0][0]

        runs = con.execute("FROM mart.quality_scorecard ORDER BY started_at DESC LIMIT 1").fetchall()
        if not runs or runs[0][4] not in ("BLOCKED", "PUBLISHED"):
            raise ValueError("Expected a completed warehouse evaluation")
        run = runs[0]
        print("Run", run[0], "| revenue gate", run[4])
        for table, source_name in [("trips", "trips.csv"), ("gps_events", "gps_events.json"),
                                   ("stream_events", "stream_events.json"), ("payments", "payments.csv"),
                                   ("vehicles", "vehicles.csv"), ("drivers", "drivers.csv"),
                                   ("service_incidents", "service_incidents.csv")]:
            check(f"refined.{table}", con.table("refined." + table).aggregate("count(*)").fetchall()[0][0],
                  manifest[source_name]["records"])
        check("Consumer envelopes with processing time", scalar("""
            SELECT count(*) FROM refined.stream_events
            WHERE source='processed_events' AND processing_time IS NOT NULL
        """), manifest["stream_events.json"]["records"])
        if lifecycle:
            differences = con.execute("""
                SELECT count(*) FROM refined.trips t FULL JOIN read_csv_auto(?) l USING(trip_id)
                WHERE t.trip_status IS DISTINCT FROM l.final_status
                   OR t.cancellation_stage IS DISTINCT FROM l.cancellation_stage
                   OR abs(t.wait_minutes - l.pickup_wait_minutes) > 0.0051
                   OR abs(t.duration_minutes - l.trip_duration_minutes) > 0.0051
                   OR (t.wait_minutes IS NULL) <> (l.pickup_wait_minutes IS NULL)
                   OR (t.duration_minutes IS NULL) <> (l.trip_duration_minutes IS NULL)
            """, [str(lifecycle)]).fetchall()[0][0]
            check("Mission D lifecycle differences", differences, 0)
        for state in ("COMPLETED", "CANCELLED"):
            check(state, con.execute("SELECT count(*) FROM refined.trips WHERE trip_status=?", [state]).fetchall()[0][0],
                  ref[state.lower() + "_trips"])
        for state, expected in ref["completed_payment_status_counts"].items():
            label = "PARTIALLY_PAID" if state == "PARTIAL" else state
            check(label, con.execute("SELECT count(*) FROM mart.reconciliation WHERE payment_state=?",
                                     [label]).fetchall()[0][0], expected)
        fares, paid = con.execute("""
            SELECT sum(expected_fare),sum(captured_amount) FROM mart.reconciliation
            JOIN refined.trips USING(trip_id,expected_fare) WHERE trip_status='COMPLETED'
        """).fetchall()[0]
        check("Completed fares (INR)", fares, Decimal(ref["completed_fares_inr"]))
        check("Successful collections (INR)", paid, Decimal(ref["successful_collections_inr"]))
        check("Net outstanding balance (INR)", fares - paid, Decimal(ref["net_balance_inr"]))
        if run[4] == "PUBLISHED":
            check("Trusted revenue (INR)", scalar("SELECT sum(net_revenue) FROM mart.revenue"), paid)
        else:
            check("Revenue rows published by blocked run", con.execute(
                "SELECT count(*) FROM mart.revenue WHERE published_run_id=?", [run[0]]).fetchall()[0][0], 0)
        for name in ANALYTICS:
            print(f"{name:<30} {len(con.table('mart.q' + name).fetchall()):>7,} result rows")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("data/refined/citypulse.duckdb"))
    parser.add_argument("--source", type=Path, default=Path("data/source"))
    parser.add_argument("--reference-dir", type=Path, default=Path("data"))
    parser.add_argument("--lifecycle", type=Path, default=Path("outputs/trip_lifecycle.csv"))
    args = parser.parse_args()
    verify(args.db, args.source, args.reference_dir, args.lifecycle)
