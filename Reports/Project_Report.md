# CityPulse | Team project report

**Day 09 · 30 December 2026 · Jyothsna, Ushodaya Namala and Shreya**

## Can operations and finance use the same run?

Operations can use the trip and demand outputs. Finance should withhold trusted revenue until the payment exceptions are resolved. The local historical replay processed every event, yet 1,954 of 22,500 completed trips failed payment reconciliation.

## From source to dashboard

1. Jyothsna prepared synthetic inputs, ingestion checks and governance controls. All seven source checksums matched the shared manifest. Raw inputs preserve the starting point for replay.
2. Ushodaya processed the event stream, grouped events by event time, reconstructed trip outcomes and calculated vehicle utilisation. The consumer attached processing times to all 210,272 events.
3. Shreya loaded refined data into DuckDB, reconciled completed trips against payments and generated SQL outputs for Streamlit. The revenue mart publishes only when the financial checks permit it.
4. The team compared warehouse results with lifecycle and source references. The [handoff verification](../Evidence/Ushodaya/FULL_10_Team_Handoff_Verification.txt) recorded zero lifecycle differences.

See the [architecture diagram](../docs/Jyothsna_CityPulse_Architecture.png) and [warehouse design](../docs/Shreya_Warehouse.md). The implementation simulates GCP services locally.

## Input accounting

| Refined dataset | Rows |
|---|---:|
| Trips | 25,000 |
| GPS events | 67,500 |
| Payments | 21,522 |
| Vehicles | 500 |
| Drivers | 750 |
| Service incidents | 3,125 |
| Stream events | 210,272 |
| **Total** | **328,669** |

The stream is included in the total. It represents 121,250 trip status messages, 67,500 GPS messages and 21,522 payment messages. These counts describe records across datasets, not unique journeys.

## Financial decision

| Completed trip classification | Trips |
|---|---:|
| Paid | 20,546 |
| Unpaid | 978 |
| Partially paid | 581 |
| Overpaid | 395 |

Completed fares totalled ₹81,93,932.46. Successful collections totalled ₹77,36,870.72 in both source and target. Subtracting collections from fares gives a net outstanding balance of **₹4,57,061.74**. Overpayments offset some shortfalls in this net figure.

The [reconciliation result](../Evidence/Ushodaya/FULL_09_Warehouse_Reconciliation.txt) recorded zero orphan and duplicate payments. The remaining exceptions blocked publication. Review each affected trip, correct the payment references where justified, rerun reconciliation and verify the gate before releasing revenue.

## Analytical outputs

| SQL output | Result rows |
|---|---:|
| Demand | 10,595 |
| Trip times | 6 |
| Utilisation | 96 |
| Cancellations | 27 |
| Drivers | 5,218 |
| Revenue | 0 |
| GPS freshness | 8 |
| Incidents | 9 |
| Imbalance | 10,595 |
| Quality | 1 |

Nine outputs contained results. The empty revenue output demonstrates the publication control. Historical replay latency and freshness describe this simulation only. See the [testing report](Testing_Report.md) for verification limits.
