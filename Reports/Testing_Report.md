# CityPulse | Testing report

**Day 09 · Recorded team run · Integration commit 433499b**

The [pytest transcript](../Evidence/Ushodaya/16_Final_Team_Testing.txt) reports **46 tests passed and 10 subtests passed in 3.91 seconds**. Subtests are reported separately. This report summarizes recorded evidence. It does not claim an independent rerun.

```bash
python -m pytest tests/ -v
```

## Full-run checks

| Check | Expected behaviour | Recorded observation |
|---|---|---|
| Source integrity | Match all seven reference checksums | 7 matched |
| Stream accounting | Account for every input message | 210,272 accepted and unique |
| Windows | Preserve event counts and validate zone demand | 2,029 windows, both checks passed |
| Lifecycle | Account for all trips and agree with warehouse | 22,500 completed, 2,500 cancelled, 0 differences |
| Utilisation | Validate range, active and idle time, vehicle uniqueness and total time | All five checks passed |
| Monitoring | Track lag, backlog and failures | 61.94 s average latency, 119 s maximum, 0 backlog, 0 failed jobs |
| Collection transfer | Preserve the captured amount | ₹77,36,870.72 on both sides |
| Publication control | Withhold trusted revenue on critical discrepancies | 1,954 critical exceptions, 0 revenue rows |

[Consumer](../Evidence/Ushodaya/FULL_04_Streaming_Consumer.txt) · [Windows](../Evidence/Ushodaya/FULL_05_Event_Time_Windows.txt) · [Lifecycle](../Evidence/Ushodaya/FULL_06_Trip_Lifecycle.txt) · [Utilisation](../Evidence/Ushodaya/FULL_07_Vehicle_Utilisation.txt) · [Monitoring](../Evidence/Ushodaya/FULL_08_Cloud_Monitoring.txt) · [Handoff](../Evidence/Ushodaya/FULL_10_Team_Handoff_Verification.txt)

## Failure demonstrations

The routine replay recorded zero late events and zero dead letters. Use dedicated drills to demonstrate those paths. The following checklist separates required evidence from the full-run observations above.

| Drill | What to show | Evidence to review |
|---|---|---|
| Three deliveries of one batch | Trip and payment totals remain unchanged | [Replay screenshot](../Screenshots/Ushodaya/08_Duplicate_Replay.png) and consumer logs |
| Older status arrives last | Final trip state preserves the newer valid status | [Lifecycle failure tests](../Evidence/Ushodaya/06_Lifecycle_Failure_Tests.txt) |
| Late GPS event | Show late classification and controlled backfill | [Recovery log](../Evidence/Ushodaya/04_Late_Event_Recovery.txt) |
| Malformed message | Show rejection reason and continued processing of valid records | [Ingestion drill log](../Evidence/Jyothsna/failure_testing.txt) |
| Partial warehouse load | Compare row counts and aggregates after restart | [Warehouse tests](../tests/test_warehouse.py) and pytest transcript |
| Payment mismatch | Show blocked publication and zero trusted rows | [Warehouse result](../Evidence/Ushodaya/FULL_09_Warehouse_Reconciliation.txt) |

The full run establishes payment blocking for unpaid, partial and overpaid trips. A duplicate or orphan injection needs separate drill evidence. Verify individual drill assertions before claiming all six scenarios passed.
