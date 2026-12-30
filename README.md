# CityPulse – GCP Real-Time Mobility Data Engineering

## Day 09 | HCL Cloud Data Engineering Hackathon

## 1. Project Overview

CityPulse is a real-time mobility intelligence platform designed to
process batch and streaming data, reconstruct trip lifecycles,
reconcile payments, monitor pipeline health and deliver analytical
insights.

The project implements a reproducible local simulation of Google
Cloud Platform data engineering services.

## 2. Team Members

| Member | Responsibilities |
|---|---|
| Ushodaya Namala | Streaming, event-time processing, trip lifecycle, vehicle utilisation, monitoring, orchestration and final integration |
| Jyothsna | Data generation, ingestion, data contracts, governance and cost optimisation |
| Shreya | Warehouse, SQL analytics, payment reconciliation and Streamlit dashboard |

## 3. Technology Stack

- Python
- DuckDB
- SQL
- Streamlit
- Pytest
- Git and GitHub

## 4. GCP Architecture

| GCP Service | Local Implementation |
|---|---|
| Cloud Storage | Local storage directories |
| Pub/Sub | Python producer and consumer |
| Dataflow | Event-time processing and windowing |
| BigQuery | DuckDB warehouse |
| Cloud Composer | Python pipeline orchestration |
| Cloud Monitoring | Monitoring and alert simulation |
| IAM | Access control simulation |

## 5. Architecture Diagram

![Architecture](docs/Jyothsna_CityPulse_Architecture.png)

## 6. Dataset Summary

| Dataset | Records |
|---|---:|
| Trips | 25,000 |
| GPS Events | 67,500 |
| Payments | 21,522 |
| Vehicles | 500 |
| Drivers | 750 |
| Service Incidents | 3,125 |
| Stream Events | 210,272 |
| Total | 328,669 |

## 7. Streaming Results

| Metric | Result |
|---|---:|
| Total Events | 210,272 |
| Trip Status Events | 121,250 |
| GPS Events | 67,500 |
| Payment Events | 21,522 |
| Event-Time Windows | 2,029 |
| Dead Letter Messages | 0 |
| Backlog | 0 |

## 8. Trip Lifecycle Results

| Metric | Result |
|---|---:|
| Total Trips | 25,000 |
| Completed Trips | 22,500 |
| Cancelled Trips | 2,500 |
| Lifecycle Mismatches | 0 |
| Average Vehicle Utilisation | 11.46% |

Vehicle utilisation is calculated using active trip minutes divided
by available vehicle minutes multiplied by 100, with overlapping
intervals handled to prevent double-counting.

## 9. Payment Reconciliation

| Category | Count |
|---|---:|
| Paid | 20,546 |
| Unpaid | 978 |
| Partially Paid | 581 |
| Overpaid | 395 |
| Duplicate Payments | 0 |
| Orphan Payments | 0 |
| Critical Discrepancies | 1,954 |

| Financial Metric | Amount |
|---|---:|
| Expected Fares | ₹81,93,932.46 |
| Successful Collections | ₹77,36,870.72 |
| Net Outstanding Balance | ₹4,57,061.74 |

### Financial Quality Gate

Status: BLOCKED

The synthetic dataset contains 1,954 payment discrepancies.
Trusted revenue publication is intentionally blocked by the
financial quality gate. Operational analytics remain available.

## 10. Pipeline Execution

Run from the repository root using the configured virtual environment.

### Sample Execution

    python main.py --mode sample

### Full Execution

    python main.py --mode full

### Automated Testing

    python -m pytest tests/ -v

## 11. Monitoring Results

| Metric | Result |
|---|---:|
| Unique Events | 210,272 |
| Maximum Latency | 119 seconds |
| Average Latency | 61.94 seconds |
| Failed Jobs | 0 |
| Backlog | 0 |
| Total Alerts | 0 |
| Monitoring Status | HEALTHY |

## 12. Analytical Outputs

1. Zone Demand Analysis
2. Trip Time Analysis
3. Vehicle Utilisation
4. Cancellation Analysis
5. Driver Performance
6. Revenue Analysis
7. GPS Freshness
8. Service Incidents
9. Demand Imbalance
10. Data Quality Scorecard

The revenue output contains zero published rows because the
financial quality gate is active.

## 13. Testing Results

- 46 automated tests passed
- 10 subtests passed
- Seven source checksums verified
- Zero lifecycle mismatches
- Five vehicle utilisation checks passed
- Financial publication blocking verified

## 14. Project Documentation

- [Project Report](Reports/Project_Report.md)
- [Testing Report](Reports/Testing_Report.md)
- [Ushodaya Contribution](Reports/Ushodaya_Contribution.md)
- [Jyothsna Contribution](docs/Jyothsna_Day09_Individual_Contribution.md)
- [Shreya Contribution](Reports/Shreya_Contribution.md)
- [Warehouse Documentation](docs/Shreya_Warehouse.md)
- [Data Handoff](docs/CityPulse_Data_Handoff.md)
- [Architecture Diagram](docs/Jyothsna_CityPulse_Architecture.png)
- [Execution Evidence](Evidence/Ushodaya/)
- [Output Screenshots](Screenshots/Ushodaya/)

## 15. Final Integration

The complete team implementation was integrated through
Pull Request #4 and merged into the main branch.

The project demonstrates scalable data engineering concepts,
streaming reliability, failure recovery, data governance,
financial reconciliation and operational observability through
local GCP service simulations.
