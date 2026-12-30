"""Exercise the deployed Streamlit script against an actual DuckDB file."""
from pathlib import Path

from streamlit.testing.v1 import AppTest

from tests.warehouse_fixtures import write_fixture
from warehouse.pipeline import Policy, run


def test_dashboard_and_revenue_gate(tmp_path, monkeypatch):
    write_fixture(tmp_path)
    db = tmp_path / "test.duckdb"
    policy = Policy(("SUCCESS",), 120, "timestamp")
    monkeypatch.setenv("CITYPULSE_DB", str(db))
    run(tmp_path, db, "good", policy)
    app = Path(__file__).resolve().parents[1] / "dashboard/app.py"
    ui = AppTest.from_file(str(app), default_timeout=15).run()
    assert [m.value for m in ui.metric] == ["8", "6", "5.5 min", "800.50"]
    assert len(ui.get("plotly_chart")) == 2
    for value in ("Payments", "Quality", "SQL explorer"):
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
