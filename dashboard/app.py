"""Run from the repository root with streamlit run dashboard/app.py --server.address 127.0.0.1."""

import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
DB = Path(os.getenv("CITYPULSE_DB", ROOT / "data/refined/citypulse.duckdb"))
QUERIES = {
    "01_demand": "Five-minute booking demand",
    "02_trip_times": "Pickup waits and ride durations",
    "03_utilisation": "Fleet utilisation",
    "04_cancellations": "Cancellations by channel and stage",
    "05_drivers": "Daily driver activity",
    "06_revenue": "Trusted daily revenue",
    "07_gps_freshness": "GPS freshness and lateness",
    "08_incidents": "Service incident resolution",
    "09_imbalance": "Demand and active fleet",
    "10_quality": "Pipeline scorecard",
}
TEAL, BLUE = "#10A594", "#537BD9"


def chart(fig):
    fig.update_layout(
        height=245, margin=dict(l=0, r=16, t=10, b=0),
        legend=dict(orientation="h", y=-0.15), hovermode="x unified",
        xaxis=dict(showgrid=False), yaxis=dict(rangemode="tozero"),
    )
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})


def operations(db, published):
    demand = db.sql("SELECT * FROM mart.q01_demand").df()
    if demand.empty:
        st.info("No booking windows are available for this run.")
        return
    zones = demand.service_zone.dropna().unique()
    label, control = st.columns([3, 1], vertical_alignment="center")
    zone = control.selectbox("Pickup zone", [None, *sorted(zones)],
                             format_func=lambda z: z or "All pickup zones",
                             label_visibility="collapsed")
    times = db.sql("SELECT * FROM mart.q02_trip_times").df()
    revenue = db.sql("SELECT * FROM mart.q06_revenue").df() if published else None
    if zone:
        demand = demand[demand.service_zone == zone]
        times = times[times.service_zone == zone]
        if published:
            revenue = revenue[revenue.service_zone == zone]

    start, end = demand.window_start.min(), demand.window_start.max()
    label.caption(f"Booking windows  ·  {start:%d %b %Y, %H:%M} – {end:%d %b %Y, %H:%M} UTC")
    bookings, rides, wait, money = st.columns(4)
    bookings.metric("Bookings", f"{demand.bookings.sum():,}", border=True)
    rides.metric("Completed trips", f"{demand.completed_trips.sum():,}", border=True)
    samples = times.wait_samples.sum()
    avg_wait = (times.avg_wait_minutes * times.wait_samples).sum() / samples if samples else None
    wait.metric("Pickup wait", f"{avg_wait:.1f} min" if samples else "—", border=True)
    money.metric("Trusted net revenue", f"{revenue.net_revenue.sum():,.2f}" if published else "On hold",
                 border=True)

    left, right = st.columns([1.7, 1])
    with left.container(border=True):
        st.markdown("**Trips by booking time**")
        st.caption("Five-minute intervals · UTC")
        series = demand.groupby("window_start")[["bookings", "completed_trips"]].sum()
        fig = go.Figure()
        windows = pd.to_datetime(series.index, utc=True).tz_localize(None)
        for col, title, color in [("bookings", "Bookings", BLUE), ("completed_trips", "Completed", TEAL)]:
            if len(windows) < 80:
                fig.add_bar(x=windows, y=series[col], name=title, marker_color=color)
            else:
                fig.add_scatter(x=windows, y=series[col], name=title, line_color=color, mode="lines")
        if series.bookings.max() <= 10:
            fig.update_yaxes(dtick=1)
        chart(fig)
    with right.container(border=True):
        st.markdown("**Time per trip**")
        st.caption("Average minutes · up to eight busiest pickup zones")
        busiest = demand.groupby("service_zone").bookings.sum().nlargest(8).index
        times = times.set_index("service_zone").reindex(busiest)
        fig = go.Figure()
        for col, title, color in [("avg_wait_minutes", "Pickup wait", BLUE),
                                  ("avg_duration_minutes", "Ride", TEAL)]:
            fig.add_bar(x=times.index, y=times[col], name=title, marker_color=color)
        chart(fig)


def payments(db, published):
    if published:
        st.markdown("**Trusted revenue by day and pickup zone**")
        st.dataframe(db.sql("SELECT * FROM mart.q06_revenue").df(), hide_index=True)
    st.markdown("**Payment diagnostics**")
    st.caption("Trip-level checks are available even when publication is blocked.")
    rows = db.sql("""
        SELECT trip_id, service_zone, payment_state, expected_fare, captured_amount, duplicate_count
        FROM mart.reconciliation ORDER BY duplicate_count DESC, trip_id
    """).df()
    if rows.empty:
        st.info("No payment checks are available.")
        return
    states = rows.payment_state.value_counts()
    state = st.selectbox("Payment state", [None, *states.index],
                         format_func=lambda s: f"{s} ({states[s]:,})" if s else f"All states ({len(rows):,})")
    st.dataframe(rows[rows.payment_state == state] if state else rows, hide_index=True)


def quality(db, runs):
    st.markdown("**Latest run**")
    latest = runs.iloc[0]
    st.caption(f"Batch {latest.batch_id}  ·  Run {latest.run_id}")
    measures = ["accepted", "rejected", "duplicates", "late", "reconciled", "critical", "warnings"]
    for card, key in zip(st.columns(len(measures)), measures):
        value = latest[key]
        card.metric(key.title(), f"{value:,.0f}" if pd.notna(value) else "—", border=True)
    st.markdown("**Run history**")
    st.dataframe(runs, hide_index=True)
    st.markdown("**GPS freshness**")
    st.dataframe(db.sql("SELECT * FROM mart.q07_gps_freshness").df(), hide_index=True)


def explorer(db, published):
    name = st.selectbox("Analytical query", list(QUERIES),
                        format_func=lambda key: f"{key[:2]} · {QUERIES[key]}")
    if name not in QUERIES:
        st.error("Unknown analytical query.")
        return
    if name == "06_revenue" and not published:
        st.info("The latest run has no trusted revenue release.")
    else:
        # The view name is selected exclusively from the fixed query catalogue above.
        rows = db.table(f"mart.q{name}").df()
        st.caption(f"{len(rows):,} rows  ·  mart.q{name}")
        st.dataframe(rows, hide_index=True)
    with st.expander("View SQL"):
        st.code((ROOT / "sql/analytics" / f"{name}.sql").read_text(), language="sql")


def dashboard(db):
    db.execute("SET TimeZone='UTC'")
    runs = db.sql("SELECT * FROM mart.q10_quality ORDER BY started_at DESC").df()
    if runs.empty:
        st.info("Waiting for the first warehouse run.")
        return
    status = runs.iloc[0].status
    published = status == "PUBLISHED"
    navigation, state, refresh = st.columns([5, 1.5, 1], vertical_alignment="center")
    page = navigation.segmented_control(
        "View", ["Operations", "Payments", "Quality", "SQL explorer"],
        default="Operations", required=True, label_visibility="collapsed",
    )
    state.badge(f"Run · {status}", color="green" if published else "orange")
    refresh.button("Refresh", width="stretch")
    if not published:
        st.warning("Trusted revenue is on hold. Review the latest run in Quality.")
    if page == "Operations":
        operations(db, published)
    elif page == "Payments":
        payments(db, published)
    elif page == "Quality":
        quality(db, runs)
    else:
        explorer(db, published)


st.set_page_config(page_title="CityPulse · Mobility intelligence", layout="wide")
st.html("""
<style>
[data-testid="stMainBlockContainer"] {max-width: 1450px; padding-top: 3.8rem}
.pulse {display:flex; flex-wrap:wrap; gap:1rem; align-items:center; padding:1.25rem 1.6rem;
        background:#10283f; border-radius:16px; color:#fff}
.pulse strong {font-size:1.7rem; letter-spacing:-.04em}
.pulse small {color:#bcd5e6; margin-left:auto; font-size:.9rem}
</style>
<div class="pulse">
  <svg width="44" height="44" viewBox="0 0 44 44" aria-hidden="true">
    <rect width="44" height="44" rx="12" fill="#44e0c5"/>
    <path d="M6 23h8l5-12 7 22 4-10h8" fill="none" stroke="#10283f" stroke-width="3"
          stroke-linejoin="round" stroke-linecap="round"/>
  </svg>
  <strong>CityPulse</strong> Mobility intelligence
  <small>Local BigQuery simulation &nbsp; / &nbsp; DuckDB &nbsp; / &nbsp; UTC</small>
</div>
""")
# This local simulation has no network identity provider. Fail closed before
# opening DuckDB if the operator has not bound the listener to loopback.
# Never use a browser-supplied Host or forwarded header as authorization.
if st.get_option("server.address") not in ("127.0.0.1", "::1"):
    st.error("Local access only. Restart Streamlit with --server.address 127.0.0.1.")
    st.stop()

if not DB.is_file():
    st.info("Run the warehouse first or set CITYPULSE_DB to an existing DuckDB file.")
else:
    try:
        # Release the read lock after each refresh so the next pipeline run can write.
        with duckdb.connect(str(DB), read_only=True) as connection:
            dashboard(connection)
    except duckdb.Error:
        st.error("Warehouse unavailable. Check that the pipeline has finished, then refresh.")
