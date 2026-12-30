"""Small, deterministic warehouse test inputs. Independent of the team generator."""

import csv
import json
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path

ZONES = ("Central", "North", "Harbour")
# Minutes after 10:00 UTC, pickup zone index, pickup wait, ride length, test fare.
# A zero ride length indicates a cancellation before pickup.
RIDES = (
    (0, 0, 5, 18, "120.50"),
    (2, 0, 7, 21, "159.25"),
    (7, 2, 4, 15, "110.00"),
    (16, 1, 5, 0, "0.00"),
    (32, 1, 6, 20, "140.00"),
    (43, 2, 8, 12, "98.75"),
    (48, 0, 6, 0, "0.00"),
    (62, 2, 3, 24, "172.00"),
)


def write_fixture(directory: Path, *, scale: int = 1) -> None:
    """Write seven files to a test directory. scale=3125 gives 25k trips and 56,250 GPS."""
    if directory.resolve() == Path(__file__).resolve().parents[1] / "data/source":
        raise ValueError("Use an isolated fixture directory")
    if scale < 1:
        raise ValueError("scale must be positive")
    directory.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        def output(name):
            return stack.enter_context((directory / name).open("w", newline="", encoding="utf-8"))

        writers = {}

        def row(name, **fields):
            if name not in writers:
                writers[name] = csv.DictWriter(output(name + ".csv"), fieldnames=fields)
                writers[name].writeheader()
            writers[name].writerow(fields)
            return fields

        gps = output("gps_events.json")
        stream = output("stream_events.json")
        event_number = 0
        payment_number = 0
        base = datetime(2026, 12, 29, 10, tzinfo=UTC)

        def stamp(minute, seconds=0):
            return (base + timedelta(minutes=minute, seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")

        def event(kind, minute, payload, delay=2):
            nonlocal event_number
            event_number += 1
            event_id = f"EVT{event_number:06d}"
            if kind == "GPS":
                payload = dict(event_id=event_id, event_time=stamp(minute), **payload)
                gps.write(json.dumps(payload) + "\n")
            events.append(dict(event_id=event_id, event_type=kind, event_time=stamp(minute),
                               publish_time=stamp(minute, delay), schema_version="1.0", payload=payload))

        for group in range(scale):
            events = []
            for i, (booking, zone, wait, duration, fare) in enumerate(RIDES):
                n = group * len(RIDES) + i + 1
                car = group * 4 + i % 4 + 1
                trip, vehicle, driver = f"TRIP{n:06d}", f"VEH{car:06d}", f"DRV{car:06d}"
                if i < 4:
                    home = ZONES[(0, 1, 2, 1)[i]]
                    row("vehicles", vehicle_id=vehicle, vehicle_type=("Sedan", "Van", "Sedan", "SUV")[i],
                        capacity=(4, 7, 4, 5)[i], service_zone=home, active_flag="true")
                    row("drivers", driver_id=driver, driver_type=("Full-time", "Part-time")[i % 2],
                        home_zone=home, active_flag="true")

                start = booking + wait
                end = start + duration
                status = "COMPLETED" if duration else "CANCELLED"
                row("trips", trip_id=trip, booking_id=f"BKG{n:06d}", rider_id=f"RID{n:06d}",
                    driver_id=driver, vehicle_id=vehicle, pickup_zone=ZONES[zone], drop_zone=ZONES[(zone + 1) % 3],
                    booking_time=stamp(booking), trip_start_time=stamp(start) if duration else "",
                    trip_end_time=stamp(end) if duration else "", trip_status=status,
                    expected_fare=fare, booking_channel=("App", "Web")[i % 2])

                # For ride 1 the assignment arrives after ARRIVED but before STARTED.
                stages = [(booking, "BOOKED", 2), (booking + 1, "DRIVER_ASSIGNED", 205 if i == 0 else 2)]
                if duration or i == 6:
                    stages.append((start - 1, "ARRIVED", 2))
                if duration:
                    stages.append((start, "STARTED", 2))
                stages.append((end, status, 2))
                for seq, (minute, state, delay) in enumerate(stages, 1):
                    event("TRIP_STATUS", minute, dict(trip_id=trip, trip_status=state, driver_id=driver,
                                                      vehicle_id=vehicle, pickup_zone=ZONES[zone], source_sequence=seq), delay)

                if i < 3:
                    row("service_incidents", incident_id=f"INC{group * 3 + i + 1:06d}", trip_id=trip,
                        incident_time=stamp(start + 1), incident_type=("Traffic", "Detour", "Roadwork")[i],
                        severity=("LOW", "MEDIUM", "HIGH")[i], resolution_status="RESOLVED",
                        resolution_time=stamp(start + 4 + i * 3))
                if not duration:
                    continue
                for ping in range(3):
                    event("GPS", start + ping * 3,
                          dict(trip_id=trip, vehicle_id=vehicle, latitude=12.9 + zone * .01 + ping * .001,
                               longitude=77.6 + ping * .002, speed_kmph=22 + ping, heading=90,
                               device_id=f"DEV{car:06d}"), 900 if i == ping == 0 else 2)
                payment_number += 1
                payment = row("payments", payment_id=f"PAY{payment_number:06d}", trip_id=trip,
                              payment_time=stamp(end + 1), amount=fare, payment_status="SUCCESS",
                              payment_method=("Card", "UPI")[i % 2], transaction_reference=f"TXN{payment_number:06d}")
                event("PAYMENT", end + 1, {k: v for k, v in payment.items() if k != "payment_time"})

            for envelope in sorted(events, key=lambda item: item["publish_time"]):
                stream.write(json.dumps(envelope) + "\n")
