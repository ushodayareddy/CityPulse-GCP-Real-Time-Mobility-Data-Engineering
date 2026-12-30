import json
import csv

from pathlib import Path
from collections import defaultdict, Counter

from streaming.event_windows import parse_time

ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "data/streaming/processed/processed_events.jsonl"

OUTPUT = ROOT / "outputs"
EVIDENCE = ROOT / "Evidence/Ushodaya"

OUTPUT.mkdir(parents=True, exist_ok=True)
EVIDENCE.mkdir(parents=True, exist_ok=True)

TRANSITIONS = {
    None: {"BOOKED"},
    "BOOKED": {"DRIVER_ASSIGNED", "CANCELLED"},
    "DRIVER_ASSIGNED": {"ARRIVED", "CANCELLED"},
    "ARRIVED": {"STARTED", "CANCELLED"},
    "STARTED": {"COMPLETED"},
    "COMPLETED": set(),
    "CANCELLED": set()
}

FIELDS = [
    "trip_id",
    "driver_id",
    "vehicle_id",
    "pickup_zone",
    "final_status",
    "booking_time",
    "assigned_time",
    "arrival_time",
    "start_time",
    "end_time",
    "assignment_minutes",
    "arrival_minutes",
    "pickup_wait_minutes",
    "trip_duration_minutes",
    "lifecycle_minutes",
    "cancellation_stage",
    "valid_event_count",
    "invalid_event_count"
]


def minutes(start, end):

    if start is None or end is None:
        return None

    return round(
        (end - start).total_seconds() / 60, 2
    )


def format_time(value):

    return value.isoformat() if value else ""


def reconstruct_trip(trip_id, events):

    events = sorted(
        events,
        key=lambda event: (
            parse_time(event["event_time"]),
            int(event["payload"].get("source_sequence", 0)),
            event["event_id"]
        )
    )

    state = None

    times = {}

    rejected = []

    seen = set()

    valid_count = 0

    cancellation_stage = ""

    driver_id = ""
    vehicle_id = ""
    pickup_zone = ""

    for event in events:

        event_id = event["event_id"]

        if event_id in seen:
            continue

        seen.add(event_id)

        payload = event["payload"]

        status = payload["trip_status"]

        timestamp = parse_time(event["event_time"])

        if status not in TRANSITIONS.get(state, set()):

            rejected.append({
                "trip_id": trip_id,
                "event_id": event_id,
                "previous_status": state,
                "received_status": status,
                "event_time": event["event_time"],
                "reason": "INVALID_LIFECYCLE_TRANSITION"
            })

            continue

        if status == "CANCELLED":
            cancellation_stage = state

        state = status

        times[status] = timestamp

        valid_count += 1

        driver_id = payload.get("driver_id") or driver_id

        vehicle_id = payload.get("vehicle_id") or vehicle_id

        pickup_zone = payload.get("pickup_zone") or pickup_zone

    booked = times.get("BOOKED")
    assigned = times.get("DRIVER_ASSIGNED")
    arrived = times.get("ARRIVED")
    started = times.get("STARTED")
    completed = times.get("COMPLETED")
    cancelled = times.get("CANCELLED")

    end = completed or cancelled

    result = {
        "trip_id": trip_id,
        "driver_id": driver_id,
        "vehicle_id": vehicle_id,
        "pickup_zone": pickup_zone,
        "final_status": state or "INVALID",
        "booking_time": format_time(booked),
        "assigned_time": format_time(assigned),
        "arrival_time": format_time(arrived),
        "start_time": format_time(started),
        "end_time": format_time(end),
        "assignment_minutes": minutes(booked, assigned),
        "arrival_minutes": minutes(booked, arrived),
        "pickup_wait_minutes": minutes(booked, started),
        "trip_duration_minutes": minutes(started, completed),
        "lifecycle_minutes": minutes(booked, end),
        "cancellation_stage": cancellation_stage,
        "valid_event_count": valid_count,
        "invalid_event_count": len(rejected)
    }

    return result, rejected


def reconstruct_all(events):

    grouped = defaultdict(list)

    for event in events:

        if event["event_type"] == "TRIP_STATUS":

            trip_id = event["payload"]["trip_id"]

            grouped[trip_id].append(event)

    results = []

    rejected = []

    for trip_id in sorted(grouped):

        result, errors = reconstruct_trip(
            trip_id,
            grouped[trip_id]
        )

        results.append(result)

        rejected.extend(errors)

    return results, rejected


def main():

    if not SOURCE.exists():
        raise FileNotFoundError(
            "Run streaming.consumer first"
        )

    with SOURCE.open(encoding="utf-8") as source:

        events = [
            json.loads(line)
            for line in source
            if line.strip()
        ]

    results, rejected = reconstruct_all(events)

    if not results:
        raise ValueError("NO_TRIP_EVENTS_FOUND")

    with (OUTPUT / "trip_lifecycle.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file, fieldnames=FIELDS
        )

        writer.writeheader()
        writer.writerows(results)

    with (OUTPUT / "invalid_lifecycle_events.json").open(
        "w", encoding="utf-8"
    ) as file:

        json.dump(rejected, file, indent=4)

    counts = Counter(
        row["final_status"] for row in results
    )

    valid_events = sum(
        row["valid_event_count"]
        for row in results
    )

    trip_events = [
        event for event in events
        if event["event_type"] == "TRIP_STATUS"
    ]

    unique_events = {
        (event["payload"]["trip_id"], event["event_id"])
        for event in trip_events
    }

    assert valid_events + len(rejected) == len(unique_events)

    assert len(results) == len({
        row["trip_id"] for row in results
    })

    report = [
        "=" * 62,
        "CITYPULSE - GCP REAL-TIME MOBILITY PLATFORM",
        "MISSION D - TRIP LIFECYCLE RECONSTRUCTION",
        "=" * 62,
        f"Total Source Events       : {len(events)}",
        f"Trip Status Events        : {len(trip_events)}",
        f"Unique Trips              : {len(results)}",
        f"Completed Trips           : {counts['COMPLETED']}",
        f"Cancelled Trips           : {counts['CANCELLED']}",
        f"Valid Transitions         : {valid_events}",
        f"Invalid Transitions       : {len(rejected)}",
        "-" * 62
    ]

    for row in results[:5]:

        report.extend([
            f"Trip ID                   : {row['trip_id']}",
            f"Driver ID                 : {row['driver_id']}",
            f"Vehicle ID                : {row['vehicle_id']}",
            f"Pickup Zone               : {row['pickup_zone']}",
            f"Final Status              : {row['final_status']}",
            f"Assignment Minutes        : {row['assignment_minutes']}",
            f"Arrival Minutes           : {row['arrival_minutes']}",
            f"Pickup Wait Minutes       : {row['pickup_wait_minutes']}",
            f"Trip Duration Minutes     : {row['trip_duration_minutes']}",
            f"Lifecycle Minutes         : {row['lifecycle_minutes']}",
            "-" * 62
        ])

    report.extend([
        "Event Accounting          : PASSED",
        "Trip Uniqueness           : PASSED",
        "Lifecycle Reconstruction  : SUCCESS",
        "=" * 62
    ])

    result = "\n".join(report)

    print(result)

    (EVIDENCE / "05_Trip_Lifecycle.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
