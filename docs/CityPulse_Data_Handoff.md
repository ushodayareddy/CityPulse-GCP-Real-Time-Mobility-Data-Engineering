# CityPulse Day 09 — FINAL common-contract datasets
This handoff supersedes the earlier JSON-array files. Team members must use the same seven files from **data/source/** and not mix versions.

| File | Rows | Primary grain |
|---|---:|---|
| trips.csv | 25,000 | trip_id |
| gps_events.json | 67,500 | event_id |
| payments.csv | 21,522 | payment_id |
| vehicles.csv | 500 | vehicle_id |
| drivers.csv | 750 | driver_id |
| service_incidents.csv | 3,125 | incident_id |
| stream_events.json | 210,272 | event_id |
| Total | 328,669 | file records, not distinct business records |

## Common agreement
IDs are TRIP000001, DRV000001, VEH000001, PAY000001, EVT000001, RID000001 style. Booking, incident, transaction and device IDs have distinct stable prefixes. UTC timestamps are ISO 8601, ending Z (e.g. 2026-12-30T10:00:00Z). Simulation event dates cover December 1–7, 2026, with possible trip activity beyond the booking window. All data is synthetic. CSVs retain required PDF columns. Additional columns are expected_fare and booking_channel in trips, resolution_time in incidents; GPS also has schema_version for validation. Amounts are decimal strings in INR. Cancelled trips have no trip start/end time and fare 0.
**Both source .json files are JSON Lines:** one complete JSON object per line, no outer array. Stream/GPS schema_version is the string "1.0". Manifests, audit and configuration files use conventional JSON, not JSON Lines.
 
## Stream consumption contract
Event types: TRIP_STATUS, GPS, PAYMENT. For TRIP_STATUS, payload.trip_status is one of BOOKED, DRIVER_ASSIGNED, ARRIVED, STARTED, COMPLETED, CANCELLED. Payload includes trip_id, booking_id, rider_id, driver_id, vehicle_id, pickup_zone, drop_zone, booking_channel, expected_fare and integer source_sequence. event_time is lifecycle event time. GPS payload contains the GPS source record; payment payload contains the payment CSV record. GPS envelope and payload have matching event_id and event_time; payment_time matches its envelope event_time. Envelopes are sorted by publish_time then event_id (publish delay 5–119 seconds). IDs are assigned during generation, not chronological order.
Example reader: `with open("data/source/stream_events.json", encoding="utf-8") as f: events = [json.loads(line) for line in f]` (requires import json). Use DuckDB read_json_auto(..., format='newline_delimited') or equivalent.
Do NOT double count GPS and payments present in both batch and stream: GPS event_id, payment_id/transaction_reference, and trip_id are business keys. Use envelope event_id for message replay, not trip_id for deduplicating distinct trip statuses. 
Baseline contains 22,500 completed and 2,500 cancelled trips. There are deliberate unpaid, partial and overpaid completed-trip cases; no intentional malformed or orphan baseline records. Keep failure injections in isolated copies. Verify data/citypulse_source_manifest.json checksums and data/citypulse_financial_reference.json reference figures.
