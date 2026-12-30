# CityPulse — Day 09, Mission A & G (Jyosthna)
Reproducible local GCP simulation. Python 3.10+; standard library only. Use this FINAL aligned package only; it supersedes the initial ZIP. Run commands from the repository root, not from inside the Python package.

## Run on Windows CMD
The ZIP includes the already-generated seven source files. Do NOT regenerate over the shared dataset. Use `python` (or `py` if needed).

```bat
python -m citypulse_ingestion.verify_sources
python -m citypulse_ingestion.ingest --batch day09_aligned --date 2026-12-30 --require-all
python -m citypulse_ingestion.ingest --batch day09_aligned --date 2026-12-30 --require-all
python -m citypulse_ingestion.governance
python -m citypulse_ingestion.drills
python -m unittest discover -s tests -p "test_citypulse_jyothsna.py" -v
```

Expected: 328,669 accepted, 0 rejected for base; 7 skipped objects for replay, 0 newly accepted records; IAM decisions PASS; cost test the reduction shown by the governance command; poison/malformed drills PASS; 16 tests OK. Replay counters are prior committed totals, not newly inserted records; the individual SKIP messages prove zero raw/curated rewrites. For a new local generation run use `python -m citypulse_ingestion.generate --output generated/data/source --trips 25000`. Verify generated output with explicit --landing/--manifest. The seed is fixed.

## Layout
- data/source: seven immutable shared input files; data manifest, financial reference.
- contracts/: GPS and stream/trip contract documentation.
- citypulse_ingestion/: generator, validation, ingestion, verifier, governance and failure drills.
- governance/: IAM policy, retention/security design.
- docs/: data handoff, architecture PNG and DOT, individual contribution report.
- evidence/: reference run text logs, representative audit, IAM and cost evidence. Do not present as personal Windows screenshots. Capture your own commands/screenshots.
- citypulse_runtime/: generated storage, audit, cost and local files. Do not commit it.

Add the following to the team .gitignore without replacing existing rules:
```
/citypulse_runtime/
/generated/
__pycache__/
*.pyc
```

Raw path: citypulse_runtime/storage/raw/source=trips/ingestion_date=2026-12-30/batch_id=day09_aligned/trips.csv; analogous curated/quarantine/dead_letter paths. Each raw directory contains object_audit.json. Source checksums are SHA-256; all committed output files have content hashes. The latest invocation summary is under citypulse_runtime/audits. Object audit is the per-source commit marker. New arrivals must use a new batch ID. For same-batch equality, raw and artifacts are verified before skipping. Corruption is reported (not silently overwritten). Single-runner local model; if interrupted during exclusive raw file creation, investigate and preserve damaged raw before using a new batch. This demo is not a transactional distributed storage system. Record acceptance is structural; reference and business lifecycle checks are separate. JSON Lines inputs are parsed per line, with accepted records held in memory and source files capped at 256 MiB; future scale requires streaming parser/object sharding. Require full source manifests independently using verify_sources.

## Evidence screenshots to capture on YOUR computer
01 source verification; 02 full ingestion; 03 exact replay; 04 raw/curated/audit folder; 05 failure drill; 06 IAM/cost; 07 automated tests; 08 architecture; 09 Git commit/push. Save to Screenshots/Jyothsna/ and stage explicitly.

## Git workflow
Clone team repository when Usha shares URL, switch to your assigned branch (create only if not present), copy package contents into repository root. Do not overwrite unrelated files. Run tests; use git status and git add scoped paths. Do NOT push directly to main. The large JSON Lines source is intentionally supplied in its original format. If the remote rejects file size, coordinate LFS or published dataset archive with the leader rather than modifying shared input. Open pull request to main for leader review. Team must independently execute integration and remaining failure drills.

## Ownership and limitations
Missions A/G are the implementation here. Usha owns B/D; Shreya owns C/E/F. No deployed cloud services; IAM decision examples are only simulations. Architecture diagram shows planned equivalents, not completed end-to-end cloud deployment. Baseline includes ordinary out-of-order arrivals, intentional financial differences, overlapping GPS/payment stream copies; the team must deduplicate. See docs/CityPulse_Data_Handoff.md.
