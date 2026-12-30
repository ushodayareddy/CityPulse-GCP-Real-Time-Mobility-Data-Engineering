import sys
import json
import csv
import uuid
import time
import shutil
import subprocess

from pathlib import Path
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]

EVIDENCE = ROOT / "Evidence/Ushodaya"
OUTPUT = ROOT / "outputs"
RUNS = ROOT / "data/streaming/pipeline_runs"

for folder in [EVIDENCE, OUTPUT, RUNS]:
    folder.mkdir(parents=True, exist_ok=True)


STAGES = [
    ("PubSub Producer",
     ["-m", "streaming.producer"]),

    ("PubSub Consumer",
     ["-m", "streaming.consumer"]),

    ("Event Time Windows",
     ["-m", "streaming.event_windows"]),

    ("Trip Lifecycle",
     ["-m", "processing.trip_lifecycle"]),

    ("Vehicle Utilisation",
     ["-m", "processing.vehicle_utilisation"]),

    ("Cloud Monitoring",
     ["-m", "monitoring.monitor"]),

    ("Automated Testing",
     ["-m", "pytest",
      "tests/test_trip_lifecycle.py",
      "tests/test_vehicle_utilisation.py",
      "-q"])
]


def now():
    return datetime.now(timezone.utc).isoformat()


def prepare_workspace(run_id):

    workspace = RUNS / run_id

    workspace.mkdir(parents=True, exist_ok=False)

    for folder in [
        "streaming",
        "processing",
        "monitoring",
        "tests"
    ]:

        shutil.copytree(
            ROOT / folder,
            workspace / folder,
            ignore=shutil.ignore_patterns(
                "__pycache__", "*.pyc"
            )
        )

    return workspace


def run_pipeline():

    run_id = "PIPE_" + uuid.uuid4().hex[:12]

    started_at = now()
    start_timer = time.perf_counter()

    workspace = prepare_workspace(run_id)

    records = []

    print("=" * 72)
    print("CITYPULSE - MASTER PIPELINE ORCHESTRATION")
    print("GCP CLOUD COMPOSER LOCAL SIMULATION")
    print("=" * 72)
    print("Pipeline ID :", run_id)
    print("Mode        : Isolated Sample Execution")
    print("Start Time  :", started_at)
    print("-" * 72)

    for number, (stage, command) in enumerate(STAGES, 1):

        stage_start = now()
        timer = time.perf_counter()

        try:

            result = subprocess.run(
                [sys.executable, *command],
                cwd=workspace,
                capture_output=True,
                text=True,
                timeout=300
            )

            status = (
                "SUCCESS"
                if result.returncode == 0
                else "FAILED"
            )

            output = result.stdout
            error = result.stderr

        except subprocess.TimeoutExpired:

            status = "FAILED"
            output = ""
            error = "STAGE_TIMEOUT"

        except Exception as exception:

            status = "FAILED"
            output = ""
            error = str(exception)

        duration = round(
            time.perf_counter() - timer, 4
        )

        log_file = workspace / f"stage_{number:02d}.log"

        log_file.write_text(
            output + "\n" + error,
            encoding="utf-8"
        )

        record = {
            "pipeline_id": run_id,
            "stage_number": number,
            "stage_name": stage,
            "status": status,
            "started_at": stage_start,
            "ended_at": now(),
            "duration_seconds": duration
        }

        records.append(record)

        print(
            f"{number:02d} | "
            f"{stage:<26} | "
            f"{status:<10} | "
            f"{duration:.4f} sec"
        )

        if status == "FAILED":

            print("Failure detected:", stage)
            print((error or output)[-2000:])
            print("Remaining stages stopped.")

            break

    successful = sum(
        row["status"] == "SUCCESS"
        for row in records
    )

    failed = sum(
        row["status"] == "FAILED"
        for row in records
    )

    skipped = len(STAGES) - len(records)

    status = (
        "SUCCESS"
        if successful == len(STAGES)
        else "FAILED"
    )

    duration = round(
        time.perf_counter() - start_timer, 4
    )

    summary = {
        "pipeline_id": run_id,
        "mode": "SAMPLE",
        "start_time": started_at,
        "end_time": now(),
        "total_stages": len(STAGES),
        "successful_stages": successful,
        "failed_stages": failed,
        "skipped_stages": skipped,
        "duration_seconds": duration,
        "pipeline_status": status,
        "stages": records
    }

    with (OUTPUT / "pipeline_run_log.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=records[0].keys()
        )

        writer.writeheader()
        writer.writerows(records)

    summary_text = json.dumps(summary, indent=4)

    (OUTPUT / "pipeline_summary.json").write_text(
        summary_text,
        encoding="utf-8"
    )

    (workspace / "pipeline_summary.json").write_text(
        summary_text,
        encoding="utf-8"
    )

    report = [
        "=" * 72,
        "CITYPULSE - PIPELINE EXECUTION SUMMARY",
        "=" * 72,
        f"Pipeline ID        : {run_id}",
        "Execution Mode     : SAMPLE",
        f"Total Stages       : {len(STAGES)}",
        f"Successful Stages  : {successful}",
        f"Failed Stages      : {failed}",
        f"Skipped Stages     : {skipped}",
        f"Execution Duration : {duration} seconds",
        f"Pipeline Status    : {status}",
        "=" * 72
    ]

    result = "\n".join(report)

    print(result)

    evidence = [
        "CITYPULSE - PIPELINE ORCHESTRATION",
        ""
    ]

    for row in records:

        evidence.append(
            f"{row['stage_number']:02d} | "
            f"{row['stage_name']:<26} | "
            f"{row['status']:<10} | "
            f"{row['duration_seconds']} sec"
        )

    evidence.extend(["", result])

    (EVIDENCE / "12_Pipeline_Orchestration.txt").write_text(
        "\n".join(evidence) + "\n",
        encoding="utf-8"
    )

    if status != "SUCCESS":
        raise SystemExit(1)

    return summary


if __name__ == "__main__":
    run_pipeline()
