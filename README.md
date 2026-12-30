# CityPulse | Real-time mobility data engineering

**HCL Hackathon · Day 09 · 30 December 2026**

CityPulse reconstructs trips from synthetic mobility events and checks whether completed fares agree with successful collections. In the recorded full run, 22,500 trips completed and 2,500 were cancelled. Operations remained available while the warehouse withheld trusted revenue because 1,954 completed trips had payment exceptions.

## Architecture

![CityPulse architecture](docs/Jyothsna_CityPulse_Architecture.png)

The team ran a local GCP simulation. Local files represent Cloud Storage, a Python producer and consumer simulate Pub/Sub, event-time processing models Dataflow, and DuckDB executes the warehouse logic locally. Python orchestration and monitoring represent Composer and Cloud Monitoring. Streamlit displays the results. No live GCP deployment is claimed.

## Run from the repository root

Use the configured project virtual environment. For a full replay, prepare the seven shared sources following the [handoff notes](docs/CityPulse_Data_Handoff.md).

```bash
python main.py --help
python main.py --mode sample
python -m pytest tests/ -v
python main.py --mode full
```

Inspect [the full run summary](outputs/full_pipeline_summary.json) and [stage logs](Evidence/Ushodaya/). Use the DuckDB file from the same run for dashboard verification. A successful sample run alone does not verify the full dataset.

## Review the results

| Owner | Responsibility | Evidence |
|---|---|---|
| Jyothsna | Sources, ingestion and governance | [Contribution](docs/Jyothsna_Day09_Individual_Contribution.md) |
| Ushodaya Namala | Streaming, lifecycle, orchestration and integration | [Contribution](Reports/Ushodaya_Contribution.md) |
| Shreya | Warehouse, reconciliation, SQL and dashboard | [Contribution](Reports/Shreya_Contribution.md) |

[Project report](Reports/Project_Report.md) · [Testing report](Reports/Testing_Report.md) · [Warehouse design](docs/Shreya_Warehouse.md) · [Screenshots](Screenshots/Ushodaya/) · [Demo guide](docs/Demo_Script.md)
