# CityPulse | Shreya Thapa Magar

**Day 09 · Data Warehouse and Analytics Engineer · Missions C, E and F**

GitHub [@shreya4018](https://github.com/shreya4018) · [Individual branch](https://github.com/ushodayareddy/CityPulse-GCP-Real-Time-Mobility-Data-Engineering/tree/shreya-warehouse-reconciliation-analytics)

## What I built

| Mission | Implementation | Verification |
|---|---|---|
| C · Warehouse | A Python runner loads CSV, JSON Lines and consumer output into DuckDB. SQL ranks events, reconstructs trips, merges changes and records run and rejection history. | Three copies of the same 61 messages leave 61 unique events, 8 trips and 6 payments. |
| E · Reconciliation | The payment model compares captured amounts against expected fares. It detects duplicate and orphan payments, produces a quality scorecard and protects the last trusted revenue release. | A forced stop left 8 trips, 6 payments and zero published rows. Retry produced three zone totals. An extra duplicate and orphan blocked publication. |
| F · Analytics | Ten SQL views and a Streamlit dashboard cover demand, trip times, utilisation, cancellations, drivers, revenue, GPS, incidents, supply and quality. | The Streamlit test exercised four views and verified that a blocked run hides trusted revenue. |

## Verification summary

All 28 automated tests passed after review. See the [regression results](../Evidence/Shreya/02_tests.txt) and [full-data retest](../Evidence/Shreya/06_review.txt). I tested the dashboard with both databases. The recovery fixture showed 8 bookings and 800.50 in trusted revenue. The team run showed 25,000 bookings, 22,500 completions and an 8.5-minute mean pickup wait. Its Payments view kept the diagnostics available while the revenue gate was closed.

## Results

The small fixture has eight bookings, two cancellations and six paid trips. Expected fares and net revenue are both **800.50**. The mismatch test raises incoming payment amounts to **1,041.50**. The published run ID and its **800.50** total stay unchanged. The corrected retry restores publication.

The scale run loaded 25,000 trips, 56,250 GPS records, 18,750 payments and 190,625 stream envelopes. Revenue and expected fares both reached **2,501,562.50**. The fixture repeats a deterministic eight-trip scenario to test volume. Its distributions are synthetic.

I also ran Ushodaya's producer and consumer functions with 61 fixture events in an isolated directory. The warehouse loaded all 61 processed envelopes, flagged the late GPS event and reconciled six payments. I then checked the [full team dataset](../Evidence/Shreya/05_team_integration.txt) separately. All seven SHA-256 checksums matched and 210,272 consumer events loaded. The SQL warehouse agreed with Mission D on all 25,000 lifecycles, including 22,500 completed and 2,500 cancelled trips.

### Team reconciliation

| Completed trips | Count |
|---|---:|
| Paid | 20,546 |
| Unpaid | 978 |
| Partially paid | 581 |
| Overpaid | 395 |

The independent reference and the warehouse agree on ₹8,193,932.46 in completed fares and ₹7,736,870.72 in collections. The net balance is ₹457,061.74. The source intentionally includes 1,954 discrepancies. The strict run withheld revenue, with zero duplicate or orphan payments. The screenshots and ten CSV exports show the separate recovery fixture.

To repeat this check after the team modules and inputs are available together, use a fresh working directory with an empty consumer checkpoint. Feed the team's JSON Lines to the producer, then run the consumer, windows, lifecycle and warehouse. The strict gate returns exit code 2 for this batch. The verification command checks the amounts and confirms that the blocked run published no rows.

```sh
python -c 'import json; from streaming.producer import publish_events, SOURCE; print(publish_events(json.loads(line) for line in SOURCE.open(encoding="utf-8")))'
python -m streaming.consumer
python -m streaming.event_windows
python -m processing.trip_lifecycle
python -m warehouse.pipeline --batch-id full-consumer-run --processed-events data/streaming/processed/processed_events.jsonl
python -m tests.verify_team_handoff
```

## Reproduce the demonstration

Use Python 3.11 at the repository root. The demo uses a dedicated database and does not change the team inputs.

```sh
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pytest -q
python -m tests.warehouse_demo
python -m tests.warehouse_demo --scale
CITYPULSE_DB=data/refined/shreya_demo.duckdb python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

## Video walkthrough

1. Run the demo. Explain the three schemas and point out that the refined commit survives the injected failure.
2. Compare the published run IDs before and after the mismatch. Show why a second copy of a transaction cannot increase trusted revenue.
3. Open Operations and filter by pickup zone. In Payments, compare captured amounts to expected fares. In Quality, identify the failed, recovered, blocked and corrected runs.
4. Open SQL explorer and show how query 03 merges overlaps or how query 06 reads only the trusted table. Close with the scale run and explain that all services here are local simulations.

[Model guide and integration command](../docs/Shreya_Warehouse.md) · [Recovery log](../Evidence/Shreya/01_recovery_and_gate.txt) · [Tests](../Evidence/Shreya/02_tests.txt) · [Scale results](../Evidence/Shreya/03_scale.txt) · [Consumer handoff](../Evidence/Shreya/04_consumer_handoff.txt) · [Query results](../Evidence/Shreya/analytics) · [Screenshots](../Screenshots/Shreya)
