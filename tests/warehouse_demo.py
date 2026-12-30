"""Reproduce the Mission C/E/F release, failure drills and scale test on isolated data."""
import argparse
import csv
import json
import platform
import time
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from tests.warehouse_fixtures import write_fixture
from warehouse.pipeline import run, Policy, SQL

POLICY = Policy(("SUCCESS",), 120, "timestamp")
DEMO = SQL.parent / "data/refined/shreya_demo.duckdb"


def snapshot(db):
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute("""
            SELECT (SELECT count(*) FROM refined.trips), (SELECT count(*) FROM refined.payments),
                   (SELECT count(*) FROM mart.revenue), (SELECT sum(net_revenue) FROM mart.revenue),
                   (SELECT max(published_run_id) FROM mart.revenue)
        """).fetchone()


def drills(source, db):
    write_fixture(source)
    try:
        run(source, db, "01-partial-load", POLICY, fail_after_refined=True)
    except RuntimeError as exc:
        assert str(exc) == "Injected failure after refined commit"
    else:
        raise AssertionError("Expected the warehouse to fail at the refined checkpoint")
    assert snapshot(db) == (8, 6, 0, None, None)
    print("01  FAILED as injected | refined 8 trips and 6 payments | 0 published rows")

    released = run(source, db, "02-recovery", POLICY)
    good = snapshot(db)
    assert good == (8, 6, 3, Decimal("800.50"), released["run_id"])
    print("02  PUBLISHED on retry | 8 trips | 6 payments | 3 zone rows | net 800.50")
    print("    Published run", good[4])

    path = source / "payments.csv"
    clean = path.read_text()
    first = clean.splitlines()[1]
    orphan = first.replace("PAY000001", "PAY999999").replace("TRIP000001", "TRIP999999")
    path.write_text(clean + first + "\n" + orphan + "\n")
    held = run(source, db, "03-mismatch", POLICY)
    assert (held["status"], held["duplicate_payments"], held["orphan"]) == ("BLOCKED", 1, 1)
    assert snapshot(db) == good
    print("03  BLOCKED | 1 duplicate | 1 orphan | source", held["source_amount"],
          "| target", held["target_amount"])
    print("    Trusted amounts and published run unchanged", snapshot(db)[4])

    path.write_text(clean)
    final = run(source, db, "04-corrected", POLICY)
    assert snapshot(db) == (*good[:4], final["run_id"])
    print("04  PUBLISHED after correction | same counts and net 800.50 | run", final["run_id"])


def scale_test(source, db):
    write_fixture(source, scale=3125)
    start = time.monotonic()
    summary = run(source, db, "scale-25000", POLICY)
    print(json.dumps(summary, default=str, indent=2))
    print("Warehouse runtime seconds (fixture creation excluded)", round(time.monotonic()-start, 2))
    with duckdb.connect(str(db), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        for table, expected in (("trips", 25000), ("gps_events", 56250),
                                ("payments", 18750), ("stream_events", 190625)):
            count = con.execute(f"SELECT count(*) FROM refined.{table}").fetchone()[0]
            print("refined." + table, count)
            assert count == expected
        for path in sorted((SQL / "analytics").glob("*.sql")):
            print(path.stem, len(con.execute(f"FROM mart.q{path.stem}").fetchall()), "rows")
        assert summary["status"] == "PUBLISHED"
        revenue = con.execute("SELECT sum(net_revenue) FROM mart.revenue").fetchone()[0]
        assert revenue == summary["source_amount"] == summary["expected_total"] == Decimal("2501562.50")
        print("PASS | counts verified | ten views executed | trusted total matches source payments and fares")


def export_queries(db, directory):
    directory.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        for path in sorted((SQL / "analytics").glob("*.sql")):
            result = con.execute(f"FROM mart.q{path.stem}")
            with (directory / f"{path.stem}.csv").open("w", newline="") as handle:
                writer = csv.writer(handle, lineterminator="\n")
                writer.writerow(col[0] for col in result.description)
                writer.writerows(result.fetchall())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", action="store_true", help="Test 25k trips in a temporary database")
    parser.add_argument("--export", type=Path, help="Directory for ten drill query results")
    args = parser.parse_args()
    print("CityPulse | Shreya | isolated synthetic fixtures | Python", platform.python_version(),
          "| DuckDB", duckdb.__version__)
    DEMO.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=DEMO.parent) as scratch:
        folder = Path(scratch)
        database = folder / "demo.duckdb"
        if args.scale:
            scale_test(folder, database)
        else:
            drills(folder, database)
            if args.export:
                export_queries(database, args.export)
            database.replace(DEMO)
            print("Local dashboard database", DEMO.relative_to(SQL.parent))
