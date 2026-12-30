"""End-to-end Mission C/E checks through the production runner, using isolated files."""
import json
from decimal import Decimal

import duckdb
import pytest

from tests.warehouse_fixtures import write_fixture
from warehouse.pipeline import Policy, run

POLICY = Policy(("SUCCESS",), 120, "timestamp")


@pytest.fixture
def files(tmp_path):
    write_fixture(tmp_path)
    return tmp_path


def load(files, policy=POLICY, **options):
    return run(files, files / "test.duckdb", "test", policy, **options)


def query(files, sql):
    with duckdb.connect(str(files / "test.duckdb"), read_only=True) as con:
        con.execute("SET TimeZone='UTC'")
        return con.execute(sql).fetchall()


def events(files):
    return [json.loads(line) for line in (files / "stream_events.json").read_text().splitlines()]


def save_events(files, rows):
    (files / "stream_events.json").write_text("".join(json.dumps(row) + "\n" for row in rows))


def test_replay_three_times_with_late_gps_and_out_of_order_status(files):
    save_events(files, events(files) * 3)
    result = load(files)
    assert (result["duplicates"], result["late"], result["reconciled"]) == (122, 1, 6)
    assert result["status"] == "PUBLISHED"
    assert result["source_amount"] == result["target_amount"] == Decimal("800.50")
    assert query(files, "SELECT count(*),sum(net_revenue) FROM mart.revenue") == [(3, Decimal("800.50"))]
    assert query(files, "SELECT count(*) FROM refined.stream_events") == [(61,)]
    assert query(files, "SELECT count(*) FROM refined.gps_events") == [(18,)]
    assert query(files, "SELECT count(*) FROM refined.trips") == [(8,)]
    assert query(files, """SELECT trip_status,wait_minutes,duration_minutes,lifecycle_valid
                           FROM refined.trips WHERE trip_id='TRIP000001'""") == [("COMPLETED", 5, 18, True)]
    assert query(files, """SELECT cancellation_stage FROM refined.trips
                           WHERE trip_status='CANCELLED' ORDER BY trip_id""") == [("DRIVER_ASSIGNED",), ("ARRIVED",)]


def test_refined_commit_survives_failure_then_recovers(files):
    with pytest.raises(RuntimeError, match="after refined"):
        load(files, fail_after_refined=True)
    assert query(files, "SELECT status FROM raw.processing_runs") == [("FAILED",)]
    assert query(files, "SELECT count(*) FROM refined.payments") == [(6,)]
    assert query(files, "SELECT count(*) FROM mart.revenue") == [(0,)]
    for _ in range(2):
        assert load(files)["status"] == "PUBLISHED"
    assert query(files, "SELECT count(*),sum(amount) FROM refined.payments") == [(6, Decimal("800.50"))]
    assert query(files, "SELECT sum(paid_trips),sum(net_revenue) FROM mart.revenue") == [(6, Decimal("800.50"))]
    assert query(files, "SELECT count(*) FROM raw.arrivals") == [(312,)]


def test_duplicate_or_orphan_blocks_and_preserves_prior_release(files):
    original = load(files)
    path = files / "payments.csv"
    clean = path.read_text()
    first = clean.splitlines()[1]
    orphan = first.replace("PAY000001", "PAY999999").replace("TRIP000001", "TRIP999999")
    path.write_text(clean + first + "\n" + orphan + "\n")
    result = load(files)
    assert (result["status"], result["orphan"], result["duplicate_payments"]) == ("BLOCKED", 1, 1)
    assert result["source_amount"] == Decimal("1041.50")
    assert result["target_amount"] == Decimal("800.50")
    assert query(files, "SELECT reason FROM raw.rejected_events ORDER BY reason") == [
        ("DUPLICATE_PAYMENT",), ("ORPHAN_PAYMENT",)]
    assert query(files, "SELECT DISTINCT published_run_id FROM mart.revenue") == [(original["run_id"],)]
    path.write_text(clean)
    assert load(files)["status"] == "PUBLISHED"


def test_same_reference_different_id_is_never_counted_twice(files):
    path = files / "payments.csv"
    first = path.read_text().splitlines()[1]
    path.write_text(path.read_text() + first.replace("PAY000001", "PAY999999") + "\n")
    result = load(files)
    assert result["status"] == "BLOCKED" and result["duplicate_payments"] == 1
    assert result["captured_total"] == Decimal("800.50")
    assert query(files, "SELECT count(*) FROM mart.revenue") == [(0,)]


def test_unpaid_partial_overpaid_and_configurable_gate(files):
    save_events(files, [e for e in events(files) if e["event_type"] != "PAYMENT"])
    path = files / "payments.csv"
    path.write_text(path.read_text().replace("120.50,SUCCESS", "120.50,FAILED")
                    .replace("159.25", "59.25").replace("110.00", "111.00"))
    first = load(files)
    assert (first["status"],first["unpaid"],first["partial"],first["overpaid"]) == ("BLOCKED", 1, 1, 1)
    assert query(files, "SELECT count(*) FROM mart.revenue") == [(0,)]
    assert load(files, Policy(("SUCCESS",), 120, "timestamp", 3))["status"] == "PUBLISHED"
    assert query(files, "SELECT sum(net_revenue) FROM mart.revenue") == [(Decimal("581.00"),)]


def test_processed_envelopes_are_authoritative_and_sequence_breaks_ties(files):
    rows = events(files)
    for row in rows:
        row["processing_time"] = "2026-12-29T13:00:00Z"
        if row["event_id"] == "EVT000002":
            row["event_time"] = "2026-12-29T10:04:00Z"
            row["event_id"] = "EVT999999"  # Larger ID than ARRIVED but earlier source_sequence.
        if row["event_id"] == "EVT000006":
            row["publish_time"] = "2026-12-29T10:12:00Z"  # Exactly at window end + 120s.
    processed = files / "processed_events.jsonl"
    processed.write_text("".join(json.dumps(row) + "\n" for row in rows))
    save_events(files, [])  # Keep raw landing separate from consumer output.
    result = load(files, processed_events=processed)
    assert result["status"] == "PUBLISHED" and result["late"] == 0
    assert query(files, "SELECT count(*) FROM refined.stream_events WHERE source='processed_events'") == [(61,)]
    assert query(files, "SELECT min(processing_time)::TIMESTAMP::TIME::VARCHAR FROM refined.gps_events") == [("13:00:00",)]


def test_invalid_coordinates_and_json_are_traceable_and_valid_events_continue(files):
    path = files / "gps_events.json"
    bad = json.loads(path.read_text().splitlines()[0])
    bad.update(event_id="EVT888888", latitude=91)
    path.write_text(path.read_text() + json.dumps(bad) + "\n{bad\n")
    result = load(files)
    assert (result["status"],result["rejected"]) == ("PUBLISHED", 2)
    assert query(files, """SELECT reason FROM raw.rejected_events JOIN raw.arrivals USING(run_id,source,row_no)
                           ORDER BY row_no""") == [("INVALID_COORDINATES",), ("MALFORMED_JSON",)]
    assert query(files, "SELECT count(*) FROM refined.gps_events") == [(18,)]


def test_invalid_order_and_bad_amount_fail_closed(files):
    rows = events(files)
    for row in rows:
        if row["event_id"] == "EVT000005":
            row["event_time"] = "2026-12-29T10:02:00Z"
    save_events(files, rows)
    path = files / "payments.csv"
    path.write_text(path.read_text().replace("120.50", "-12.34"))
    result = load(files)
    assert result["status"] == "BLOCKED" and result["critical"] == 3 and result["rejected"] == 1
    assert query(files, "SELECT reason FROM raw.rejected_events") == [("INVALID_AMOUNT",)]
    assert query(files, "SELECT trip_id FROM refined.trips WHERE NOT lifecycle_valid") == [("TRIP000001",)]


def test_incremental_stream_only_payment_and_stale_update(files):
    path = files / "payments.csv"
    path.write_text(path.read_text().splitlines()[0] + "\n")
    assert load(files)["status"] == "PUBLISHED"
    rows = events(files)
    old = next(row for row in rows if row["event_type"] == "PAYMENT")
    old.update(event_id="EVT999999", event_time="2026-12-29T10:00:00Z")
    old["payload"]["payment_status"] = "PENDING"
    save_events(files, [old])
    assert load(files)["status"] == "PUBLISHED"
    assert query(files, "SELECT sum(net_revenue) FROM mart.revenue") == [(Decimal("800.50"),)]


def test_contract_failure_is_audited(files):
    (files / "payments.csv").write_text("wrong_header\n")
    with pytest.raises(ValueError, match="missing columns"):
        load(files)
    assert query(files, "SELECT status FROM raw.processing_runs") == [("FAILED",)]
