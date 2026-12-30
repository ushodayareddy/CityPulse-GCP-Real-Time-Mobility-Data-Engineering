from pathlib import Path
from copy import deepcopy

from processing.trip_lifecycle import (
    reconstruct_trip,
    reconstruct_all
)

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "Evidence/Ushodaya"

EVIDENCE.mkdir(parents=True, exist_ok=True)


def create_event(number, status, minute, trip="TRIP000001"):

    return {
        "event_id": f"{trip}_EVT{number:03d}",
        "event_type": "TRIP_STATUS",
        "event_time": f"2026-12-30T10:{minute:02d}:00Z",
        "publish_time": f"2026-12-30T10:{minute:02d}:05Z",
        "schema_version": "1.0",
        "payload": {
            "trip_id": trip,
            "driver_id": "DRV000001",
            "vehicle_id": "VEH000001",
            "pickup_zone": "ZONE_A",
            "trip_status": status,
            "source_sequence": number
        }
    }


def normal_events():

    return [
        create_event(1, "BOOKED", 0),
        create_event(2, "DRIVER_ASSIGNED", 3),
        create_event(3, "ARRIVED", 6),
        create_event(4, "STARTED", 9),
        create_event(5, "COMPLETED", 12)
    ]


def test_normal_lifecycle():

    result, errors = reconstruct_trip(
        "TRIP000001", normal_events()
    )

    assert result["final_status"] == "COMPLETED"
    assert result["trip_duration_minutes"] == 3
    assert result["pickup_wait_minutes"] == 9
    assert result["lifecycle_minutes"] == 12
    assert not errors


def test_out_of_order():

    events = normal_events()

    shuffled = [
        events[0],
        events[3],
        events[1],
        events[4],
        events[2]
    ]

    result, errors = reconstruct_trip(
        "TRIP000001", shuffled
    )

    expected, _ = reconstruct_trip(
        "TRIP000001", events
    )

    assert result == expected
    assert not errors


def test_reverse_order():

    events = normal_events()[::-1]

    result, errors = reconstruct_trip(
        "TRIP000001", events
    )

    assert result["final_status"] == "COMPLETED"
    assert result["valid_event_count"] == 5
    assert not errors


def test_duplicate_events():

    events = normal_events() * 3

    result, errors = reconstruct_trip(
        "TRIP000001", events
    )

    assert result["valid_event_count"] == 5
    assert result["final_status"] == "COMPLETED"
    assert result["trip_duration_minutes"] == 3
    assert not errors


def test_cancel_after_booking():

    events = [
        create_event(1, "BOOKED", 0),
        create_event(2, "CANCELLED", 2)
    ]

    result, errors = reconstruct_trip(
        "TRIP000001", events
    )

    assert result["final_status"] == "CANCELLED"
    assert result["cancellation_stage"] == "BOOKED"
    assert result["trip_duration_minutes"] is None
    assert not errors


def test_cancel_after_assignment():

    events = normal_events()[:2]

    events.append(
        create_event(3, "CANCELLED", 5)
    )

    result, errors = reconstruct_trip(
        "TRIP000001", events
    )

    assert result["final_status"] == "CANCELLED"
    assert result["cancellation_stage"] == "DRIVER_ASSIGNED"
    assert not errors


def test_cancel_after_arrival():

    events = normal_events()[:3]

    events.append(
        create_event(4, "CANCELLED", 8)
    )

    result, errors = reconstruct_trip(
        "TRIP000001", events
    )

    assert result["final_status"] == "CANCELLED"
    assert result["cancellation_stage"] == "ARRIVED"
    assert not errors


def test_impossible_sequence():

    events = [
        create_event(1, "BOOKED", 0),
        create_event(2, "DRIVER_ASSIGNED", 3),
        create_event(3, "ARRIVED", 6),
        create_event(4, "COMPLETED", 7),
        create_event(5, "STARTED", 9)
    ]

    result, errors = reconstruct_trip(
        "TRIP000001", events
    )

    assert len(errors) == 1
    assert errors[0]["received_status"] == "COMPLETED"
    assert errors[0]["reason"] == "INVALID_LIFECYCLE_TRANSITION"
    assert result["final_status"] == "STARTED"


def test_stale_event_protection():

    events = normal_events()

    stale = create_event(
        99, "DRIVER_ASSIGNED", 4
    )

    stale["publish_time"] = "2026-12-30T10:20:00Z"

    events.append(stale)

    result, errors = reconstruct_trip(
        "TRIP000001", events
    )

    assert result["final_status"] == "COMPLETED"
    assert result["trip_duration_minutes"] == 3
    assert len(errors) == 1
    assert errors[0]["event_id"] == stale["event_id"]


def test_multiple_trips():

    trip_one = normal_events()

    trip_two = [
        create_event(1, "BOOKED", 0, "TRIP000002"),
        create_event(2, "CANCELLED", 4, "TRIP000002")
    ]

    trip_three = [
        create_event(1, "BOOKED", 0, "TRIP000003"),
        create_event(2, "DRIVER_ASSIGNED", 2, "TRIP000003")
    ]

    results, errors = reconstruct_all(
        trip_one + trip_two + trip_three
    )

    statuses = {
        row["trip_id"]: row["final_status"]
        for row in results
    }

    assert len(results) == 3
    assert statuses["TRIP000001"] == "COMPLETED"
    assert statuses["TRIP000002"] == "CANCELLED"
    assert statuses["TRIP000003"] == "DRIVER_ASSIGNED"
    assert not errors


def main():

    tests = [
        ("Normal Lifecycle", test_normal_lifecycle),
        ("Out-of-Order Events", test_out_of_order),
        ("Reverse Event Order", test_reverse_order),
        ("Duplicate Replay", test_duplicate_events),
        ("Cancel After Booking", test_cancel_after_booking),
        ("Cancel After Assignment", test_cancel_after_assignment),
        ("Cancel After Arrival", test_cancel_after_arrival),
        ("Impossible Sequence", test_impossible_sequence),
        ("Stale Event Protection", test_stale_event_protection),
        ("Multiple Trip Isolation", test_multiple_trips)
    ]

    report = [
        "=" * 62,
        "CITYPULSE - MISSION D",
        "TRIP LIFECYCLE AUTOMATED FAILURE TESTING",
        "=" * 62
    ]

    passed = 0
    failed = 0

    for number, (name, function) in enumerate(tests, 1):

        try:

            function()

            report.append(
                f"TEST {number:02d} | {name:<32} | PASSED"
            )

            passed += 1

        except Exception as error:

            report.append(
                f"TEST {number:02d} | {name:<32} | FAILED"
            )

            report.append(repr(error))

            failed += 1

    report.extend([
        "=" * 62,
        f"Total Test Cases    : {len(tests)}",
        f"Passed              : {passed}",
        f"Failed              : {failed}",
        f"Success Rate        : {passed / len(tests) * 100:.1f}%",
        "=" * 62
    ])

    if failed == 0:
        report.append("ALL 10 LIFECYCLE TESTS PASSED")
    else:
        report.append("LIFECYCLE TESTING FAILED")

    result = "\n".join(report)

    print(result)

    (EVIDENCE / "06_Lifecycle_Failure_Tests.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )

    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
