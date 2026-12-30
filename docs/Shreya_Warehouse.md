# CityPulse warehouse and analytics

The local Python runner and DuckDB SQL simulate BigQuery datasets, SQL models and publication checks. Streamlit reads a DuckDB file in read-only mode. No GCP resources are deployed. For the reproducible fixture and video sequence, see [Shreya's contribution](../Reports/Shreya_Contribution.md).

## Integration

Supply the seven agreed files in `data/source/`. The pipeline accepts JSON Lines for both JSON files. For a processed feed, supply the consumer output from the **same batch**. The runner preserves the original stream in raw storage and uses only the processed envelopes for stream transformations. Omitting the option runs directly from source envelopes.

```sh
python -m warehouse.pipeline --batch-id citypulse-001 \
  --processed-events data/streaming/processed/processed_events.jsonl \
  --resolution-unit timestamp
python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

The team contract uses ISO UTC resolution timestamps, the default. Leave resolution_time empty for unresolved incidents. Pass `--resolution-unit minutes` or `seconds` if the generator supplies a duration. Default database is `data/refined/citypulse.duckdb`. Override via `--db` and point Streamlit at the same file using `CITYPULSE_DB`. Use one writer at a time. Repeat a run on the same database to replay or add a batch. A new run ID records every attempt. If a CLI run exits with code 2, review the blocked scorecard before retrying. Technical failures exit nonzero and have a FAILED audit record.

After the team merges the streaming modules, run the producer, consumer, event window and lifecycle modules in order before the warehouse.

```sh
python -m streaming.producer
python -m streaming.consumer
python -m streaming.event_windows
python -m processing.trip_lifecycle
```

The integration API is `warehouse.pipeline.run(source_dir, db_path, batch_id, policy, processed_events=...)`. Use `Policy(("SUCCESS",), 120, "timestamp")` for the fixture. The return value is the latest scorecard dictionary. The consumer handoff was checked at commit `3ea232a` using the producer's `publish_events` with fixture envelopes. Its standalone sample generator creates independent test data, so avoid mixing that sample with unrelated trip and payment files.

## Model order and grain

Scripts in `sql/warehouse` are executed in numeric order. The runner ranks rows and issues a MERGE between dependent stages. Analytical files in `sql/analytics` are standalone DuckDB SELECT statements exposed as `mart.q01_demand` through `mart.q10_quality`.

| Object | One row per key | BigQuery date partition | Suggested cluster keys |
|---|---|---|---|
| raw.arrivals | run_id, source, row_no | ingestion date | batch_id, source |
| raw.processing_runs | run_id | start date | batch_id, status |
| raw.source_totals | run_id, source | run date via audit | source, run_id |
| raw.rejected_events | run_id, source, row_no | rejection date | reason, business_key |
| refined.bookings / refined.trips | trip_id in each table | booking date | pickup_zone, vehicle_id, trip_id |
| refined.stream_events | event_id | event date | event_type, trip_id |
| refined.gps_events | event_id | event date | vehicle_id, trip_id |
| refined.payments | payment_id | payment date | trip_id, transaction_reference |
| refined.service_incidents | incident_id | incident date | trip_id, severity |
| refined.vehicles / refined.drivers | vehicle_id / driver_id | unpartitioned small dimensions | service_zone / home_zone if large |
| mart.reconciliation | trip_id | UTC booking day | service_zone, payment_state |
| mart.revenue | UTC booking day, service_zone | day | service_zone |

The partition and cluster columns describe the BigQuery design. DuckDB runs locally without BigQuery's physical layout or billing model. Date predicates restrict business-day scans in BigQuery. Zone and vehicle keys group common filters, while trip and transaction keys help selective investigations. For production, persist the audit start date on source totals and materialise high-use daily aggregates. The local model merges facts by key and recalculates lifecycle and reconciliation across stored history so a late correction can revise a prior day. It does not delete missing source keys.

## Local safety and retention

Use a dedicated warehouse directory. On macOS and Linux the runner restricts the directory to its owner (0700) and database to owner read/write (0600). The writer retries short read locks for up to 1.5 seconds. A failed connection is recorded in a private adjacent .failures.log file when SQL audit tables are unavailable.

Streamlit checks for a loopback bind before opening the database. Run only on a trusted single-user machine. Do not expose this demo through a proxy or tunnel. Shared hosting would require identity and access controls.

MERGE statements live in fixed SQL files. Only ten named analytics queries are registered through DuckDB's view API. Each must be one SELECT. Keep the checked-out SQL directory trusted. External file access is disabled during refinement.

The local simulation keeps raw payloads for the latest 30 attempts by default. Set `--retain-raw-runs N` to change this window. Archive before replaying if older payloads are required. Audit summaries and rejection reasons remain. Valid unmatched payments are kept separately for retry when their booking arrives. A supplied empty consumer file cannot replace a populated raw stream.

Repeated successful payment IDs in distinct stream events within a batch block revenue. A pending-to-success update is allowed. Conflicting bookings are withheld and block publication. On equal timestamps the CSV payment retains precedence across batches.

## Quality and recovery rules

- A CSV header failure aborts the load. Raw JSON Lines retain malformed text. A run, source and row number join a rejection to its original record. Source totals distinguish accepted rows, invalid rows and repeated IDs. Raw arrivals include replays in the retention window. Do not sum them as business facts.
- Use UTC. Stream schema version must be the string `1.0`. Order status by event time, payload source sequence, then event ID. Late means publication strictly after the five-minute window end plus 120 seconds, configurable with `--lateness-seconds`. The warehouse retains late history. Missing GPS publish times stay unknown. A missing processing time falls back to warehouse ingestion.
- Invalid identifiers, amounts or timestamps for trips and payments are critical. Invalid status transitions flag the trip and block publication. Invalid GPS coordinates or speed outside 0–250 km/h, malformed JSON, duplicate transport messages and late events are warnings. Repeated transport IDs cannot multiply business totals.
- CSV and stream observations of one payment ID are merged. Prefer the newest payment time, using the CSV at an exact tie. A stream payment without payment_time uses event_time. The default captured status is SUCCESS, matching the streaming example. Repeat `--captured-status` to specify another set. Noncaptured amounts do not fund revenue. The measure sums unique captured amounts and makes no deduction for fees or refunds absent from the contract.
- Duplicate payment rows in the CSV, multiple captured IDs with one transaction reference, orphan payments and unexpected captures on noncompleted trips block publication. Compare completed-trip fares in fixed-point decimals. Equal, zero, lower and higher captures produce PAID, UNPAID, PARTIALLY_PAID and OVERPAID. A zero-fare trip with zero capture is balanced. Pending final team agreement, the local default allows zero fare discrepancies. `--allowed-mismatches N` tolerates up to N unpaid, partial or overpaid trips combined. It never overrides duplicate, orphan or invalid-record blocks.
- The scorecard counts accepted and rejected input rows for the run, deduplication findings, late stream IDs and reconciled paid trips across the current warehouse. Source amount is incoming CSV amount. Target amount represents those valid CSV keys after MERGE. Expected and captured totals are the full current portfolio. Freshness measures finish time minus latest event time, so synthetic dates affect it.
- Refined data, rejection details and diagnostic reconciliation commit before revenue publication. An injected stop with `--fail-after-refined` leaves the last published revenue table intact. Correct the input and replay. A successful release replaces daily totals and marks the run PUBLISHED atomically. A BLOCKED run retains the last good release and the dashboard suppresses it until recovery.

## Analytics definitions and lineage

Demand counts bookings in five-minute UTC windows by pickup zone. Pickup wait is booking to start. Utilisation merges overlapping rides per active vehicle, clips to day and observed event windows, then divides busy seconds by available fleet seconds. Daily driver activity uses UTC booking day. The team has proposed 06:00, 14:00 and 22:00 UTC shift boundaries. These are awaiting approval, so the daily view makes no shift assignment. Supply is active vehicles assigned to the zone, a proxy for availability. The incident metric averages known resolution durations. Revenue belongs to booking day and pickup zone.

Trace a zone total to individual fares and captures with the following query on a published run. The release ID links to the audit. The refined source and row keys identify the original booking.

```sql
SELECT m.published_run_id, m.day, m.service_zone, r.trip_id, r.expected_fare,
       r.captured_amount, t.run_id, t.source, t.row_no
FROM mart.revenue m
JOIN mart.reconciliation r USING (day, service_zone)
JOIN refined.trips t USING (trip_id)
JOIN raw.processing_runs p ON p.run_id=m.published_run_id
WHERE p.run_id=(SELECT run_id FROM raw.processing_runs ORDER BY started_at DESC LIMIT 1)
  AND r.payment_state <> 'NOT_DUE';
```

Recreate the ten CSV outputs with `python -m tests.warehouse_demo --export outputs/shreya`. Run IDs, audit timestamps and processing lag vary by execution.
