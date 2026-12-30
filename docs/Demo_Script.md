# CityPulse | Three-person demo

**Suggested duration 4 minutes.** Open the files before recording. Use the existing run so the audience can follow one dataset throughout.

### 01 · Ushodaya · 0:00–0:25

Show the README and architecture diagram.

“Welcome to CityPulse. We wanted to answer two questions. How many trips actually finished, and can we trust the revenue figure? We simulated a GCP mobility pipeline locally. Jyothsna will show where our data comes from.”

### 02 · Jyothsna · 0:25–1:10

Open FULL_01_Source_Verification.txt and FULL_02_Batch_Ingestion.txt. Point to the seven inputs and the manifest.

“We generated synthetic trip, GPS, payment, vehicle, driver, incident and streaming data. Together they contain 328,669 records. The stream is already part of that total. We checked the shared inputs so each team member could work from the same data. All seven checksums matched. I also documented access decisions and ingestion controls. Ushodaya will show how we converted the messages into trip outcomes.”

### 03 · Ushodaya · 1:10–2:15

Show FULL_04, the end of FULL_05, FULL_06 and FULL_08 in Evidence/Ushodaya.

“Our consumer accepted 210,272 messages. A single trip generates several updates, so counting messages would overstate demand. We grouped events by when they occurred and processed 2,029 windows. We then reconstructed each trip’s final state. Of 25,000 trips, 22,500 completed and 2,500 were cancelled. We checked these outcomes against the warehouse and found zero differences. The replay ended with no backlog. We tested late-event recovery separately because this run had no late messages. Shreya will explain what happened when we checked the money.”

### 04 · Shreya · 2:15–3:35

Show dashboard screenshots 34–37 and FULL_09_Warehouse_Reconciliation.txt. Zoom in on the payment breakdown.

“We loaded the refined records into DuckDB and used SQL to compare completed fares with successful collections. The source and warehouse agreed on the amount collected. But did every completed trip receive the right payment? We found 978 unpaid trips, 581 partial payments and 395 overpayments. That left a net gap of about 4.57 lakh rupees. The publication rule blocked trusted revenue. You can see zero revenue rows here, while the operations dashboard still shows demand and cancellations. This lets operations continue while finance investigates.”

### 05 · Ushodaya · 3:35–4:00

Show the last line of 16_Final_Team_Testing.txt and PR #4.

“Our team recorded 46 passing tests and 10 passing subtests. We merged the integrated pipeline through pull request four. The main result is that we could explain all 25,000 trip outcomes and prevent 1,954 payment exceptions from entering a trusted revenue report. Thank you.”
