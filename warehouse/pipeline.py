"""CityPulse DuckDB warehouse. Run with python -m warehouse.pipeline --help."""
import argparse
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import uuid4

import duckdb

from warehouse.inputs import land

SQL = Path(__file__).resolve().parents[1] / "sql"


@dataclass(frozen=True)
class Policy:
    captured_statuses: tuple[str, ...] = ("SUCCESS",)
    lateness_seconds: int = 120
    resolution_unit: str = "timestamp"
    allowed_mismatches: int = 0

    def __post_init__(self):
        if not self.captured_statuses or not all(s.strip() for s in self.captured_statuses):
            raise ValueError("Specify at least one captured payment status")
        if min(self.lateness_seconds, self.allowed_mismatches) < 0:
            raise ValueError("Thresholds must be nonnegative")
        if self.resolution_unit not in ("timestamp", "minutes", "seconds"):
            raise ValueError("Unknown resolution unit")


def _script(con, name):
    con.execute((SQL / "warehouse" / f"{name}.sql").read_text())


def _merge(con, table, key):
    """The table and key names below are fixed internal model names, never CLI input."""
    # Rank within a source first. A matching event/payment in both exports is a mirror.
    priority = {
        "gps_events": "publish_time NULLS LAST, ",
        "payments": "payment_time DESC, (source='payments') DESC, ",
    }.get(table, "")
    critical = {
        "bookings": "true",
        "payments": "true",
        "stream_events": "event_type IN ('TRIP_STATUS','PAYMENT')",
    }.get(table, "false")
    guard = {
        "stream_events": "s.source='processed_events' AND t.source<>'processed_events'",
        "gps_events": "(t.publish_time IS NULL AND s.publish_time IS NOT NULL) OR "
                      "(s.source='processed_events' AND t.source<>'processed_events')",
        "payments": "s.payment_time >= t.payment_time",
        "bookings": "coalesce(s.trip_end_time,s.trip_start_time,s.booking_time) >= "
                    "coalesce(t.trip_end_time,t.trip_start_time,t.booking_time)",
    }.get(table, "true")
    con.execute(f"""
        CREATE TEMP TABLE ranked_{table} AS
        SELECT *, row_number() OVER (
            PARTITION BY source,{key} ORDER BY (reason IS NOT NULL), {priority} row_no
        ) AS rn FROM st_{table};

        INSERT INTO raw.rejected_events (run_id,source,row_no,business_key,reason,severity)
        SELECT run_id, source, row_no, {key},
               coalesce(reason, CASE WHEN source='payments' THEN 'DUPLICATE_PAYMENT'
                                     ELSE 'DUPLICATE_ID' END),
               CASE WHEN (reason IS NOT NULL AND ({critical})) OR source='payments'
                    THEN 'CRITICAL' ELSE 'WARNING' END
        FROM ranked_{table}
        WHERE (reason IS NOT NULL OR rn>1)
          AND (source NOT IN ('stream_events','processed_events') OR '{table}'='stream_events');

        CREATE TEMP TABLE incoming_{table} AS
        SELECT * EXCLUDE(reason,rn) FROM ranked_{table} WHERE reason IS NULL AND rn=1
        QUALIFY row_number() OVER (PARTITION BY {key} ORDER BY {priority} row_no)=1;

        CREATE TABLE IF NOT EXISTS refined.{table} AS FROM incoming_{table} LIMIT 0;
        MERGE INTO refined.{table} t USING incoming_{table} s ON t.{key}=s.{key}
        WHEN MATCHED AND {guard} THEN UPDATE BY NAME
        WHEN NOT MATCHED THEN INSERT BY NAME;
    """)


def _refine(con):
    _script(con, "01_stage")
    for table, key in (("vehicles", "vehicle_id"), ("drivers", "driver_id"),
                       ("bookings", "trip_id"), ("service_incidents", "incident_id")):
        _merge(con, table, key)
    _script(con, "02_events")
    _merge(con, "stream_events", "event_id")
    _script(con, "03_facts")
    _merge(con, "gps_events", "event_id")
    _merge(con, "payments", "payment_id")
    _script(con, "04_trips")
    _script(con, "05_reconcile")
    for path in sorted((SQL / "analytics").glob("*.sql")):
        con.execute(f"CREATE OR REPLACE VIEW mart.q{path.stem} AS {path.read_text()}")


def run(source_dir, db_path, batch_id, policy: Policy, *, processed_events=None, fail_after_refined=False):
    """Return the run scorecard. Preserve a committed refined checkpoint on a publication failure."""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    run_id = str(uuid4())
    with duckdb.connect(str(db_path)) as con:
        con.execute("SET TimeZone='UTC'")
        _script(con, "00_schema")
        con.execute("""
            CREATE TEMP TABLE settings AS SELECT ? AS run_id, ? AS batch_id,
                ? AS captured_statuses, ? AS lateness_seconds, ? AS resolution_unit, ? AS allowed_mismatches,
                ? AS use_processed
        """, [run_id, batch_id, [s.strip().upper() for s in policy.captured_statuses],
              policy.lateness_seconds, policy.resolution_unit, policy.allowed_mismatches, processed_events is not None])
        con.execute("""
            INSERT INTO raw.processing_runs (run_id,batch_id,status,policy) VALUES (?,?,'RUNNING',?)
        """, [run_id, batch_id, json.dumps(asdict(policy))])
        try:
            con.begin()
            land(con, Path(source_dir), Path(processed_events) if processed_events else None)
            con.commit()
            con.begin()
            _refine(con)
            con.commit()
            if fail_after_refined:
                raise RuntimeError("Injected failure after refined commit")
            con.begin()
            critical = con.execute("SELECT critical FROM raw.processing_runs WHERE run_id=?", [run_id]).fetchone()[0]
            if critical == 0:
                _script(con, "06_publish")
            con.execute("UPDATE raw.processing_runs SET status=?, finished_at=now() WHERE run_id=?",
                        ["BLOCKED" if critical else "PUBLISHED", run_id])
            con.commit()
        except Exception as error:
            try:
                con.rollback()
            except duckdb.TransactionException:
                pass  # No open transaction at the injected checkpoint.
            con.execute("UPDATE raw.processing_runs SET status='FAILED', finished_at=now(), error=? WHERE run_id=?",
                        [str(error)[:1000], run_id])
            raise
        result = con.execute("SELECT * FROM mart.quality_scorecard WHERE run_id=?", [run_id])
        return dict(zip([col[0] for col in result.description], result.fetchone()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("data/source"))
    parser.add_argument("--db", type=Path, default=Path("data/refined/citypulse.duckdb"))
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--processed-events", type=Path, help="Optional processed JSONL envelopes")
    parser.add_argument("--captured-status", action="append", help="Repeat for each captured status")
    parser.add_argument("--lateness-seconds", type=int, default=120)
    parser.add_argument("--resolution-unit", choices=["timestamp", "minutes", "seconds"], default="timestamp")
    parser.add_argument("--allowed-mismatches", type=int, default=0)
    parser.add_argument("--fail-after-refined", action="store_true")
    args = parser.parse_args()
    policy = Policy(tuple(args.captured_status or ["SUCCESS"]), args.lateness_seconds, args.resolution_unit,
                    args.allowed_mismatches)
    summary = run(args.source, args.db, args.batch_id, policy, processed_events=args.processed_events,
                  fail_after_refined=args.fail_after_refined)
    print(json.dumps(summary, indent=2, default=str))
    return 0 if summary["status"] == "PUBLISHED" else 2


if __name__ == "__main__":
    raise SystemExit(main())
