import csv
import json

from pathlib import Path
from collections import Counter
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

from streaming import event_windows as ew
from streaming.consumer import validate

ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "data/streaming/processed/processed_events.jsonl"

DRILL = ROOT / "data/streaming/late_event_drill"
OUTPUT = ROOT / "outputs"
EVIDENCE = ROOT / "Evidence/Ushodaya"

for folder in [DRILL, OUTPUT, EVIDENCE]:
    folder.mkdir(parents=True, exist_ok=True)


def read_events(path):
    with path.open(encoding="utf-8") as file:
        return [
            json.loads(line)
            for line in file
            if line.strip()
        ]


def recover(on_time, late_events, rows):

    unique_events = {}

    for event in on_time + late_events:

        event_id = event["event_id"]

        if event_id in unique_events:
            continue

        unique_events[event_id] = event

    gps_counts = Counter()

    for event in unique_events.values():

        if event["event_type"] != "GPS":
            continue

        event_time = ew.parse_time(event["event_time"])

        start, end = ew.get_window(event_time)

        gps_counts[start.isoformat()] += 1

    corrected = []

    for row in rows:

        updated = dict(row)

        updated["gps_events"] = gps_counts[
            row["window_start"]
        ]

        corrected.append(updated)

    return corrected


def main():

    original = read_events(SOURCE)

    late_event = {
        "event_id": "LATE_GPS_000001",
        "event_type": "GPS",
        "event_time": "2026-12-30T10:03:00Z",
        "publish_time": "2026-12-30T10:12:00Z",
        "schema_version": "1.0",
        "payload": {
            "trip_id": "TRIP000001",
            "vehicle_id": "VEH000001",
            "latitude": 17.3901,
            "longitude": 78.4901,
            "speed_kmph": 42,
            "heading": 90,
            "device_id": "DEV000001"
        }
    }

    validate(late_event, "GPS")

    assert all(
        event["event_id"] != late_event["event_id"]
        for event in original
    )

    test_events = original + [late_event]

    test_file = DRILL / "injected_events.jsonl"

    with test_file.open("w", encoding="utf-8") as file:

        for event in test_events:
            file.write(json.dumps(event) + "\n")

    with patch.multiple(
        ew,
        SOURCE=test_file,
        OUTPUT=DRILL,
        LATE=DRILL,
        EVIDENCE=DRILL
    ):
        with redirect_stdout(StringIO()):
            ew.main()

    late_events = read_events(
        DRILL / "late_events.jsonl"
    )

    late_ids = {
        event["event_id"]
        for event in late_events
    }

    assert late_event["event_id"] in late_ids

    on_time = [
        event for event in test_events
        if event["event_id"] not in late_ids
    ]

    with (DRILL / "event_time_windows.csv").open(
        encoding="utf-8"
    ) as file:

        rows = list(csv.DictReader(file))

    corrected = recover(
        on_time, late_events, rows
    )

    replayed = recover(
        on_time, late_events * 2, corrected
    )

    before = sum(
        int(row["gps_events"])
        for row in rows
    )

    after = sum(
        int(row["gps_events"])
        for row in corrected
    )

    replay_count = sum(
        int(row["gps_events"])
        for row in replayed
    )

    target_window = "2026-12-30T10:00:00+00:00"

    target_before = next(
        int(row["gps_events"])
        for row in rows
        if row["window_start"] == target_window
    )

    target_after = next(
        int(row["gps_events"])
        for row in corrected
        if row["window_start"] == target_window
    )

    assert len(original) == 16
    assert len(late_events) == 1
    assert before == 10
    assert after == 11
    assert replay_count == 11
    assert target_before == 5
    assert target_after == 6
    assert corrected == replayed

    with (OUTPUT / "corrected_event_windows.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(corrected[0].keys())
        )

        writer.writeheader()
        writer.writerows(corrected)

    with (OUTPUT / "late_event_audit.json").open(
        "w", encoding="utf-8"
    ) as file:

        json.dump(late_events, file, indent=4)

    report = [
        "=" * 60,
        "CITYPULSE - LATE EVENT FAILURE INJECTION",
        "MISSION B AND D - CONTROLLED BACKFILL",
        "=" * 60,
        f"Original Events          : {len(original)}",
        f"Events After Injection   : {len(test_events)}",
        "Injected Event ID        : LATE_GPS_000001",
        "Event Time               : 10:03:00 UTC",
        "Publish Time             : 10:12:00 UTC",
        "Window                   : 10:00 - 10:05",
        "Allowed Lateness         : 2 Minutes",
        "Acceptance Deadline      : 10:07:00 UTC",
        "Arrival Delay            : 9 Minutes",
        "-" * 60,
        f"Late Events Detected     : {len(late_events)}",
        f"On-Time Events           : {len(on_time)}",
        f"GPS Before Recovery      : {before}",
        f"GPS After Recovery       : {after}",
        f"GPS After Replay         : {replay_count}",
        f"Window GPS Before        : {target_before}",
        f"Window GPS After         : {target_after}",
        "-" * 60,
        "Late Event Detection     : PASSED",
        "Controlled Backfill      : PASSED",
        "Historical Correction    : PASSED",
        "Duplicate Prevention     : PASSED",
        "Recovery Idempotency     : PASSED",
        "=" * 60,
        "LATE EVENT RECOVERY SUCCESSFUL",
        "=" * 60
    ]

    result = "\n".join(report)

    print(result)

    (EVIDENCE / "04_Late_Event_Recovery.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
