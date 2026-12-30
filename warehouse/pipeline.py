"""CityPulse DuckDB warehouse. Run with python -m warehouse.pipeline --help."""
import argparse
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import uuid4

import duckdb

from warehouse.inputs import land
from warehouse.storage import connect_private

SQL = Path(__file__).resolve().parents[1] / "sql"


@dataclass(frozen=True)
class Policy:
    captured_statuses: tuple[str, ...] = ("SUCCESS",)
    lateness_seconds: int = 120
    resolution_unit: str = "timestamp"
    allowed_mismatches: int = 0
    retain_raw_runs: int = 30

    def __post_init__(self):
        if not self.captured_statuses or not all(s.strip() for s in self.captured_statuses):
            raise ValueError("Specify at least one captured payment status")
        if min(self.lateness_seconds, self.allowed_mismatches) < 0:
            raise ValueError("Thresholds must be nonnegative")
        if self.retain_raw_runs < 1:
            raise ValueError("Keep at least one raw run")
        if self.resolution_unit not in ("timestamp", "minutes", "seconds"):
            raise ValueError("Unknown resolution unit")


def _script(con, name):
    path = SQL / "warehouse" / (name + ".sql")
    if path.is_symlink() or path.resolve().parent != SQL / "warehouse":
        raise ValueError("Warehouse SQL must be a regular project file")
    statements = path.read_text(encoding="utf-8")
    con.execute(statements)


# Only reviewed files are executable. Filenames from a directory listing never become SQL.
ANALYTICS = (
    "01_demand", "02_trip_times", "03_utilisation", "04_cancellations", "05_drivers",
    "06_revenue", "07_gps_freshness", "08_incidents", "09_imbalance", "10_quality",
)


def _analytics(con):
    con.execute("SET schema='mart'")
    try:
        for name in ANALYTICS:
            path = SQL / "analytics" / (name + ".sql")
            if path.is_symlink() or path.resolve().parent != SQL / "analytics":
                raise ValueError("Analytics SQL must be a regular project file")
            query = path.read_text(encoding="utf-8")
            statements = con.extract_statements(query)
            if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
                raise ValueError(f"Expected one SELECT in {name}")
            con.sql(query).create_view("q" + name, replace=True)
    finally:
        con.execute("SET schema='main'")


def _refine(con):
    for stage in ("01_stage", "02_events", "03_facts", "04_trips", "05_reconcile"):
        _script(con, stage)
    _analytics(con)


def run(source_dir, db_path, batch_id, policy: Policy, *, processed_events=None, fail_after_refined=False):
    """Return the run scorecard. Preserve a committed refined checkpoint on a publication failure."""
    run_id = str(uuid4())
    with connect_private(db_path, run_id=run_id, batch_id=batch_id) as con:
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
            # Bound replay storage while retaining run summaries, rejections and pending payments.
            con.execute("""
                DELETE FROM raw.arrivals WHERE run_id IN (
                    SELECT run_id FROM raw.processing_runs
                    ORDER BY started_at DESC, run_id DESC OFFSET ?
                )
            """, [policy.retain_raw_runs])
            con.commit()
            con.begin()
            con.execute("SET enable_external_access=false")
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
    parser.add_argument("--retain-raw-runs", type=int, default=30)
    parser.add_argument("--fail-after-refined", action="store_true")
    args = parser.parse_args()
    policy = Policy(tuple(args.captured_status or ["SUCCESS"]), args.lateness_seconds, args.resolution_unit,
                    args.allowed_mismatches, args.retain_raw_runs)
    summary = run(args.source, args.db, args.batch_id, policy, processed_events=args.processed_events,
                  fail_after_refined=args.fail_after_refined)
    print(json.dumps(summary, indent=2, default=str))
    return 0 if summary["status"] == "PUBLISHED" else 2


if __name__ == "__main__":
    raise SystemExit(main())
