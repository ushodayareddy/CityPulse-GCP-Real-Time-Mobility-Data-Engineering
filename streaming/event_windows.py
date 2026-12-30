import json
import csv

from pathlib import Path
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from decimal import Decimal

ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "data/streaming/processed/processed_events.jsonl"
OUTPUT = ROOT / "outputs"
EVIDENCE = ROOT / "Evidence/Ushodaya"
LATE = ROOT / "data/streaming/late_events"

for folder in [OUTPUT, EVIDENCE, LATE]:
    folder.mkdir(parents=True, exist_ok=True)

WINDOW_MINUTES = 5
ALLOWED_LATENESS = timedelta(minutes=2)


def parse_time(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    ).astimezone(timezone.utc)


def get_window(event_time):

    start = event_time.replace(
        minute=(event_time.minute // WINDOW_MINUTES)
        * WINDOW_MINUTES,
        second=0,
        microsecond=0
    )

    end = start + timedelta(minutes=WINDOW_MINUTES)

    return start, end


def main():

    if not SOURCE.exists():
        raise FileNotFoundError(
            "Run streaming.consumer first"
        )

    windows = defaultdict(lambda: {
        "gps_events": 0,
        "trip_status_events": 0,
        "bookings": 0,
        "payments": 0,
        "payment_amount": Decimal("0.00")
    })

    zone_demand = defaultdict(int)

    late_events = []

    total_events = 0
    accepted_events = 0

    with SOURCE.open(encoding="utf-8") as file:

        for line in file:

            event = json.loads(line)

            total_events += 1

            event_time = parse_time(event["event_time"])
            publish_time = parse_time(event["publish_time"])

            start, end = get_window(event_time)

            deadline = end + ALLOWED_LATENESS

            if publish_time > deadline:

                late_events.append({
                    **event,
                    "reason": "WINDOW_LATENESS_EXCEEDED",
                    "window_start": start.isoformat(),
                    "window_end": end.isoformat()
                })

                continue

            accepted_events += 1

            key = (start, end)

            payload = event["payload"]

            if event["event_type"] == "GPS":

                windows[key]["gps_events"] += 1

            elif event["event_type"] == "TRIP_STATUS":

                windows[key]["trip_status_events"] += 1

                if payload["trip_status"] == "BOOKED":

                    windows[key]["bookings"] += 1

                    zone = payload.get(
                        "pickup_zone", "UNKNOWN"
                    )

                    zone_demand[(start, end, zone)] += 1

            elif event["event_type"] == "PAYMENT":

                windows[key]["payments"] += 1

                if payload.get("payment_status") == "SUCCESS":

                    windows[key]["payment_amount"] += Decimal(
                        str(payload["amount"])
                    )

    rows = []

    for (start, end), values in sorted(windows.items()):

        rows.append({
            "window_start": start.isoformat(),
            "window_end": end.isoformat(),
            **values
        })

    with (OUTPUT / "event_time_windows.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "window_start",
                "window_end",
                "gps_events",
                "trip_status_events",
                "bookings",
                "payments",
                "payment_amount"
            ]
        )

        writer.writeheader()
        writer.writerows(rows)

    with (OUTPUT / "zone_demand.csv").open(
        "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.writer(file)

        writer.writerow([
            "window_start",
            "window_end",
            "pickup_zone",
            "bookings"
        ])

        for (start, end, zone), count in sorted(
            zone_demand.items()
        ):

            writer.writerow([
                start.isoformat(),
                end.isoformat(),
                zone,
                count
            ])

    with (LATE / "late_events.jsonl").open(
        "w", encoding="utf-8"
    ) as file:

        for event in late_events:
            file.write(json.dumps(event) + "\n")

    gps_count = sum(r["gps_events"] for r in rows)

    trip_count = sum(
        r["trip_status_events"] for r in rows
    )

    booking_count = sum(
        r["bookings"] for r in rows
    )

    payment_count = sum(
        r["payments"] for r in rows
    )

    amount = sum(
        (r["payment_amount"] for r in rows),
        Decimal("0.00")
    )

    assert total_events == accepted_events + len(late_events)

    assert accepted_events == (
        gps_count + trip_count + payment_count
    )

    assert booking_count == sum(zone_demand.values())

    report = [
        "=" * 65,
        "CITYPULSE - GCP REAL-TIME MOBILITY PLATFORM",
        "MISSION B - EVENT TIME WINDOW PROCESSING",
        "=" * 65,
        "Window Type       : Fixed Tumbling Windows",
        "Window Duration   : 5 Minutes",
        "Allowed Lateness  : 2 Minutes",
        "Time Zone         : UTC",
        "-" * 65,
        f"{'WINDOW':<18}{'GPS':<8}{'TRIP':<8}"
        f"{'BOOKED':<10}{'PAY':<7}{'AMOUNT'}",
        "-" * 65
    ]

    for row in rows:

        start = parse_time(row["window_start"])
        end = parse_time(row["window_end"])

        label = (
            start.strftime("%H:%M")
            + "-"
            + end.strftime("%H:%M")
        )

        report.append(
            f"{label:<18}"
            f"{row['gps_events']:<8}"
            f"{row['trip_status_events']:<8}"
            f"{row['bookings']:<10}"
            f"{row['payments']:<7}"
            f"{row['payment_amount']:.2f}"
        )

    report.extend([
        "-" * 65,
        f"Total Input Events      : {total_events}",
        f"On-Time Events          : {accepted_events}",
        f"Late Events             : {len(late_events)}",
        f"Total Windows           : {len(rows)}",
        f"Total GPS Events        : {gps_count}",
        f"Total Trip Updates      : {trip_count}",
        f"Total Bookings          : {booking_count}",
        f"Total Payment Events    : {payment_count}",
        f"Successful Payment Sum  : {amount:.2f}",
        "-" * 65,
        "Event Count Validation  : PASSED",
        "Zone Demand Validation  : PASSED",
        "Window Processing       : SUCCESS",
        "=" * 65
    ])

    result = "\n".join(report)

    print(result)

    (EVIDENCE / "03_Event_Time_Windows.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
