import sys
import json
import uuid
import time
import shutil
import subprocess

from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]

EVIDENCE = ROOT / "Evidence/Ushodaya"
OUTPUT = ROOT / "outputs"
RUNS = ROOT / "data/streaming/full_runs"

for folder in [EVIDENCE, OUTPUT, RUNS]:
    folder.mkdir(parents=True, exist_ok=True)


def prepare_workspace(run_id):

    workspace = RUNS / run_id

    workspace.mkdir(parents=True, exist_ok=False)

    folders = [
        "citypulse_ingestion",
        "streaming",
        "processing",
        "monitoring",
        "warehouse",
        "dashboard",
        "contracts",
        "governance",
        "sql",
        "tests"
    ]

    for name in folders:

        source = ROOT / name

        if source.exists():

            shutil.copytree(
                source,
                workspace / name,
                ignore=shutil.ignore_patterns(
                    "__pycache__",
                    "*.pyc"
                )
            )

    (workspace / "data").mkdir(exist_ok=True)

    shutil.copytree(
        ROOT / "data/source",
        workspace / "data/source"
    )

    for file in (ROOT / "data").glob("*.json"):

        shutil.copy2(
            file,
            workspace / "data" / file.name
        )

    for folder in [
        "outputs",
        "Evidence/Ushodaya",
        "Evidence/Jyothsna",
        "Evidence/Shreya",
        "logs",
        "metadata",
        "data/raw",
        "data/refined",
        "data/curated",
        "data/quarantine"
    ]:

        (workspace / folder).mkdir(
            parents=True,
            exist_ok=True
        )

    return workspace


def run_full_pipeline():

    run_id = "FULL_" + uuid.uuid4().hex[:12]

    workspace = prepare_workspace(run_id)

    started = time.perf_counter()

    stages = [
        (
            "Source Verification",
            ["-m", "citypulse_ingestion.verify_sources"]
        ),
        (
            "Batch Ingestion",
            [
                "-m", "citypulse_ingestion.ingest",
                "--batch", "day09_aligned",
                "--date", "2026-12-30",
                "--require-all"
            ]
        ),
        (
            "Full Event Producer",
            ["-m", "streaming.full_producer"]
        ),
        (
            "Streaming Consumer",
            ["-m", "streaming.consumer"]
        ),
        (
            "Event Time Windows",
            ["-m", "streaming.event_windows"]
        ),
        (
            "Trip Lifecycle",
            ["-m", "processing.trip_lifecycle"]
        ),
        (
            "Vehicle Utilisation",
            ["-m", "processing.vehicle_utilisation"]
        ),
        (
            "Cloud Monitoring",
            ["-m", "monitoring.monitor"]
        ),
        (
            "Warehouse Reconciliation",
            [
                "-m", "warehouse.pipeline",
                "--batch-id", "full-consumer-run",
                "--processed-events",
                "data/streaming/processed/processed_events.jsonl",
                "--resolution-unit", "timestamp"
            ]
        ),
        (
            "Team Handoff Verification",
            ["-m", "tests.verify_team_handoff"]
        )
    ]

    records = []

    print("=" * 75)
    print("CITYPULSE - FULL TEAM INTEGRATION PIPELINE")
    print("=" * 75)
    print("Execution Mode : FULL")
    print("Pipeline ID    :", run_id)
    print("Source Records : 328,669")
    print("Stream Events  : 210,272")
    print("Workspace      :", workspace)
    print("=" * 75)

    for number, (name, command) in enumerate(stages, 1):

        print(
            f"\nRunning {number:02d} - {name}",
            flush=True
        )

        timer = time.perf_counter()

        try:

            process = subprocess.run(
                [sys.executable, *command],
                cwd=workspace,
                capture_output=True,
                text=True,
                timeout=3600
            )

            output = process.stdout + "\n" + process.stderr

            code = process.returncode

        except subprocess.TimeoutExpired:

            output = "STAGE TIMEOUT"
            code = -1

        duration = round(
            time.perf_counter() - timer, 3
        )

        log_name = f"FULL_{number:02d}_{name.replace(' ', '_')}.txt"

        (workspace / log_name).write_text(
            output,
            encoding="utf-8"
        )

        (EVIDENCE / log_name).write_text(
            output,
            encoding="utf-8"
        )

        if code == 0:

            status = "SUCCESS"

        elif (
            name == "Warehouse Reconciliation"
            and code == 2
            and "BLOCKED" in output.upper()
        ):

            status = "BLOCKED"

        else:

            status = "FAILED"

        records.append({
            "stage": number,
            "name": name,
            "status": status,
            "duration_seconds": duration,
            "exit_code": code
        })

        print(
            f"{number:02d} | {name:<28} | "
            f"{status:<10} | {duration:.3f} sec",
            flush=True
        )

        if status == "BLOCKED":

            print("Revenue publication blocked by quality gate.")
            print("Continuing independent verification.")

        if status == "FAILED":

            print("\nSTAGE FAILURE DETAILS")
            print(output[-3500:])
            break

    successful = sum(
        row["status"] == "SUCCESS"
        for row in records
    )

    blocked = sum(
        row["status"] == "BLOCKED"
        for row in records
    )

    failed = sum(
        row["status"] == "FAILED"
        for row in records
    )

    skipped = len(stages) - len(records)

    if failed or skipped:
        final_status = "FAILED"
    elif blocked:
        final_status = "COMPLETED_WITH_QUALITY_BLOCK"
    else:
        final_status = "SUCCESS"

    duration = round(
        time.perf_counter() - started, 3
    )

    summary = {
        "pipeline_id": run_id,
        "mode": "FULL",
        "workspace": str(workspace.relative_to(ROOT)),
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "total_stages": len(stages),
        "successful": successful,
        "quality_blocked": blocked,
        "failed": failed,
        "skipped": skipped,
        "duration_seconds": duration,
        "status": final_status,
        "stages": records
    }

    summary_json = json.dumps(summary, indent=4)

    (OUTPUT / "full_pipeline_summary.json").write_text(
        summary_json,
        encoding="utf-8"
    )

    (workspace / "full_pipeline_summary.json").write_text(
        summary_json,
        encoding="utf-8"
    )

    report = [
        "=" * 75,
        "CITYPULSE - FULL TEAM PIPELINE EXECUTION SUMMARY",
        "=" * 75,
        f"Pipeline ID        : {run_id}",
        "Execution Mode     : FULL",
        f"Total Stages       : {len(stages)}",
        f"Successful Stages  : {successful}",
        f"Quality Blocked    : {blocked}",
        f"Failed Stages      : {failed}",
        f"Skipped Stages     : {skipped}",
        f"Execution Duration : {duration} seconds",
        f"Pipeline Status    : {final_status}",
        "=" * 75
    ]

    for row in records:

        report.append(
            f"{row['stage']:02d} | "
            f"{row['name']:<28} | "
            f"{row['status']}"
        )

    result = "\n".join(report)

    print("\n" + result)

    (EVIDENCE / "15_Full_Pipeline_Execution.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )

    print("\nExecution workspace:")
    print(workspace)

    if final_status == "FAILED":
        raise SystemExit(1)

    return summary


if __name__ == "__main__":
    run_full_pipeline()
