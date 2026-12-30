"""Exercise the deployed Streamlit script against an actual DuckDB file."""
from pathlib import Path

import duckdb
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from tests.warehouse_fixtures import write_fixture
from warehouse.pipeline import Policy, run


APP = Path(__file__).resolve().parents[1] / "dashboard/app.py"


@pytest.mark.parametrize("address", [None, "0.0.0.0", "::", "192.0.2.1"])
def test_no_database_access_on_network_bind(tmp_path, monkeypatch, address):
    db = tmp_path / "test.duckdb"
    db.touch()
    monkeypatch.setenv("CITYPULSE_DB", str(db))
    monkeypatch.setattr(st, "get_option", lambda key: address)
    monkeypatch.setattr(duckdb, "connect", lambda *a, **kw: pytest.fail("Network bind opened DuckDB"))
    ui = AppTest.from_file(str(APP), default_timeout=15).run()
    assert not ui.exception and not ui.dataframe and not ui.metric
    assert "Local access only" in ui.error[0].value


def test_dashboard_and_revenue_gate(tmp_path, monkeypatch):
    monkeypatch.setattr(st, "get_option", lambda key: "127.0.0.1")
    write_fixture(tmp_path)
    db = tmp_path / "test.duckdb"
    policy = Policy(("SUCCESS",), 120, "timestamp")
    monkeypatch.setenv("CITYPULSE_DB", str(db))
    run(tmp_path, db, "good", policy)
    ui = AppTest.from_file(str(APP), default_timeout=15).run()
    assert [m.value for m in ui.metric] == ["8", "6", "5.5 min", "800.50"]
    assert len(ui.get("plotly_chart")) == 2
    ui.get("segmented_control")[0].set_value("Payments").run()
    assert len(ui.dataframe) == 2
    diagnostics = ui.dataframe[1].value
    assert list(diagnostics) == [
        "trip_id", "service_zone", "payment_state", "expected_fare", "captured_amount", "duplicate_count"
    ]
    expected = [
        ("TRIP000001", "Central", "PAID", 120.50, 120.50, 0),
        ("TRIP000002", "Central", "PAID", 159.25, 159.25, 0),
        ("TRIP000003", "Harbour", "PAID", 110.00, 110.00, 0),
        ("TRIP000004", "North", "NOT_DUE", 0.00, 0.00, 0),
        ("TRIP000005", "North", "PAID", 140.00, 140.00, 0),
        ("TRIP000006", "Harbour", "PAID", 98.75, 98.75, 0),
        ("TRIP000007", "Central", "NOT_DUE", 0.00, 0.00, 0),
        ("TRIP000008", "Harbour", "PAID", 172.00, 172.00, 0),
    ]
    assert list(diagnostics.itertuples(index=False, name=None)) == expected
    ui.selectbox[0].set_value("NOT_DUE").run()
    filtered = ui.dataframe[1].value
    assert list(filtered.itertuples(index=False, name=None)) == [expected[3], expected[6]]
    for value in ("Quality", "SQL explorer"):
        ui.get("segmented_control")[0].set_value(value).run()
        assert ui.dataframe and not ui.exception and not ui.error
    ui.selectbox[0].set_value("06_revenue").run()
    assert len(ui.dataframe[0].value) == 3
    path = tmp_path / "payments.csv"
    path.write_text(path.read_text() + path.read_text().splitlines()[1] + "\n")
    assert run(tmp_path, db, "bad", policy)["status"] == "BLOCKED"
    ui.run()
    assert ui.warning and not ui.dataframe
    ui.get("segmented_control")[0].set_value("Operations").run()
    assert ui.metric[3].value == "On hold" and not ui.exception
    ui.get("segmented_control")[0].set_value("Payments").run()
    assert len(ui.dataframe) == 1
    assert list(ui.dataframe[0].value.itertuples(index=False, name=None)) == [
        (*expected[0][:-1], 1), *expected[1:]
    ]
