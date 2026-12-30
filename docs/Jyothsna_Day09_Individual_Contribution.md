# Day 09 – CityPulse Real-Time Mobility Intelligence
**Contributor:** Gunda Jyothsna Sree  
**Role:** Data Ingestion & Cloud Governance Engineer  
**Missions:** A and G | **Branch:** jyothsna-ingestion-governance

## Objective and implementation
I prepared a reproducible local simulation of GCP Cloud Storage and ingestion governance. Deterministic source generation uses seed 909, 25,000 trips, 67,500 GPS events and 210,272 stream events. All seven files contain synthetic data and follow the team's agreed IDs, TRIP_STATUS/GPS/PAYMENT event types, string schema version 1.0, expected_fare and JSON Lines. All 328,669 source records passed structural validation and SHA-256 checks on the reference execution.

Mission A: raw, curated, quarantine and dead-letter paths use source/ingestion_date/batch_id. Original bytes are preserved; per-object JSON audit tracks identity, checksum, ingest time, processing status, accepted/rejected counts and output artifact checksums. Exact same-batch replay validates artifacts and skips reprocessing. GPS and trip contracts enforce types, coordinate/speed ranges, timestamps, event types, schema version and identifiers. Invalid records are retained with reason codes and raw object reference. Malformed JSON Lines are isolated with row-specific reason codes while valid lines continue; raw source bytes remain intact.

Mission G: local IAM policy models separate ingestion, processing and analytics identities with default deny. Analytics can read approved marts but cannot access or modify raw data. No credentials or personal information are embedded. Documented Cloud Storage lifecycle, BigQuery partitioning/clustering, least privilege, secret management and retention. A CSV partition-size experiment gave 3,629,033 broad-scan bytes and 529,375 date-filtered bytes (85.41% estimated reduction; not measured BigQuery billing).

## Testing evidence
16 automated unittest cases passed in the reference environment. Full source verification and base ingestion passed; exact batch replay skipped all seven sources. Poison GPS drill accepted a valid event while quarantining invalid coordinate and speed rows; malformed JSON also preserved raw bytes. IAM allow/deny checks passed. See Evidence/Jyothsna/ logs and machine-readable samples.

## Collaboration / integration
Prepared the original seven files, manifest, contract definitions, source-derived financial reference and integration notes with intended consumers. Usha owns streaming windows, lifecycle and replay; Shreya owns DuckDB warehouse, reconciliation and analytics. The shared architecture is an overall design, not evidence of teammates' completed execution. Final end-to-end acceptance and the remaining failure scenarios require team integration.

## Limitations and learning
The solution runs locally in Python; no actual GCP account, Pub/Sub, Cloud Storage, BigQuery or IAM deployment is claimed. Local policy decisions are not OS-level security enforcement; production would require managed IAM. JSONL parsing is line-based with a 256 MiB source-file limit, and accepted records are held in memory. Larger workloads need chunked durable state. One ingestion process per storage root is recommended. I learned deterministic dataset generation, event-contract validation, raw preservation, auditability, least privilege and cost-aware data layout.
