CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS refined;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS raw.processing_runs (
    run_id VARCHAR PRIMARY KEY, batch_id VARCHAR, started_at TIMESTAMPTZ DEFAULT now(),
    finished_at TIMESTAMPTZ, status VARCHAR, error VARCHAR,
    accepted BIGINT, rejected BIGINT, duplicates BIGINT, late BIGINT, reconciled BIGINT,
    critical BIGINT, warnings BIGINT, latest_event_time TIMESTAMPTZ,
    source_rows BIGINT, source_amount DECIMAL(20,2), target_amount DECIMAL(20,2),
    expected_total DECIMAL(20,2), captured_total DECIMAL(20,2),
    unpaid BIGINT, partial BIGINT, overpaid BIGINT, orphan BIGINT, duplicate_payments BIGINT,
    policy JSON
);

-- Keep the original JSONL text even when it cannot be parsed. CSV rows are encoded as JSON.
CREATE TABLE IF NOT EXISTS raw.arrivals (
    run_id VARCHAR, batch_id VARCHAR, source VARCHAR, row_no BIGINT,
    ingested_at TIMESTAMPTZ, body VARCHAR
);
CREATE TABLE IF NOT EXISTS raw.rejected_events (
    run_id VARCHAR, source VARCHAR, row_no BIGINT, business_key VARCHAR,
    reason VARCHAR, severity VARCHAR, rejected_at TIMESTAMPTZ DEFAULT now()
);
CREATE TABLE IF NOT EXISTS raw.source_totals (
    run_id VARCHAR, source VARCHAR, source_rows BIGINT, accepted BIGINT,
    rejected BIGINT, duplicates BIGINT, source_amount DECIMAL(20,2), target_amount DECIMAL(20,2)
);
CREATE TABLE IF NOT EXISTS mart.revenue (
    day DATE, service_zone VARCHAR, paid_trips BIGINT, unpaid_trips BIGINT,
    partial_trips BIGINT, overpaid_trips BIGINT, expected_fare DECIMAL(20,2),
    net_revenue DECIMAL(20,2), published_run_id VARCHAR,
    PRIMARY KEY (day, service_zone)
);
CREATE OR REPLACE VIEW mart.quality_scorecard AS
SELECT run_id, batch_id, started_at, finished_at, status, accepted, rejected, duplicates,
       late, reconciled, critical, warnings, latest_event_time,
       source_rows, source_amount, target_amount, expected_total, captured_total,
       unpaid, partial, overpaid, orphan, duplicate_payments,
       epoch(finished_at - latest_event_time) AS freshness_seconds
FROM raw.processing_runs;
