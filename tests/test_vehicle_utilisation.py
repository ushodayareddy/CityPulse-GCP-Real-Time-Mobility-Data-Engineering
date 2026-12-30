import pandas as pd

from processing.vehicle_utilisation import (
    calculate_utilisation
)

START = pd.Timestamp("2026-12-30T10:00:00Z")
END = pd.Timestamp("2026-12-30T11:00:00Z")


def trip(trip_id, start, end, status="COMPLETED"):

    return {
        "trip_id": trip_id,
        "vehicle_id": "VEH001",
        "final_status": status,
        "start_time": START + pd.Timedelta(minutes=start),
        "end_time": START + pd.Timedelta(minutes=end),
        "invalid_event_count": 0
    }


def calculate(rows):

    result = calculate_utilisation(
        pd.DataFrame(rows),
        START,
        END
    )

    return result.iloc[0]


def test_normal_utilisation():

    result = calculate([
        trip("T1", 0, 30)
    ])

    assert result["utilisation_percentage"] == 50


def test_duplicate_trip():

    result = calculate([
        trip("T1", 0, 30),
        trip("T1", 0, 30)
    ])

    assert result["active_minutes"] == 30
    assert result["completed_trips"] == 1


def test_overlapping_trips():

    result = calculate([
        trip("T1", 0, 30),
        trip("T2", 20, 50)
    ])

    assert result["active_minutes"] == 50


def test_cancelled_trip():

    result = calculate([
        trip("T1", 0, 30, "CANCELLED")
    ])

    assert result["active_minutes"] == 0
    assert result["utilisation_percentage"] == 0


def test_full_utilisation():

    result = calculate([
        trip("T1", 0, 60)
    ])

    assert result["utilisation_percentage"] == 100
    assert result["idle_minutes"] == 0


def test_observation_boundary():

    result = calculate([
        trip("T1", -10, 20),
        trip("T2", 50, 80)
    ])

    assert result["active_minutes"] == 30


def test_invalid_duration():

    result = calculate([
        trip("T1", 40, 20)
    ])

    assert result["active_minutes"] == 0


def test_multiple_vehicles():

    first = trip("T1", 0, 30)
    second = trip("T2", 0, 15)

    second["vehicle_id"] = "VEH002"

    results = calculate_utilisation(
        pd.DataFrame([first, second]),
        START,
        END
    )

    assert len(results) == 2

    assert sorted(
        results["utilisation_percentage"].tolist()
    ) == [25.0, 50.0]
