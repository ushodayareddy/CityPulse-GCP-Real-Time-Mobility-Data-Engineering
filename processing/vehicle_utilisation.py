import pandas as pd

from pathlib import Path
from collections import defaultdict

ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "outputs/trip_lifecycle.csv"
OUTPUT = ROOT / "outputs"
EVIDENCE = ROOT / "Evidence/Ushodaya"

OUTPUT.mkdir(parents=True, exist_ok=True)
EVIDENCE.mkdir(parents=True, exist_ok=True)


def merge_intervals(intervals):

    merged = []

    for start, end in sorted(intervals):

        if not merged or start > merged[-1][1]:

            merged.append([start, end])

        else:

            merged[-1][1] = max(
                merged[-1][1], end
            )

    return merged


def calculate_utilisation(
    df,
    window_start,
    window_end
):

    available_minutes = (
        window_end - window_start
    ).total_seconds() / 60

    if available_minutes <= 0:
        raise ValueError("INVALID_OBSERVATION_WINDOW")

    intervals = defaultdict(list)

    vehicles = sorted(
        df["vehicle_id"].dropna().unique()
    )

    completed = df[
        (df["final_status"] == "COMPLETED")
        & (df["invalid_event_count"] == 0)
    ].copy()

    completed = completed.drop_duplicates(
        subset=["trip_id"]
    )

    for _, row in completed.iterrows():

        vehicle = row["vehicle_id"]

        if pd.isna(vehicle):
            continue

        start = pd.to_datetime(
            row["start_time"], utc=True
        )

        end = pd.to_datetime(
            row["end_time"], utc=True
        )

        if pd.isna(start) or pd.isna(end):
            continue

        if end <= start:
            continue

        start = max(start, window_start)
        end = min(end, window_end)

        if start < end:

            intervals[vehicle].append(
                (start, end)
            )

    results = []

    for vehicle in vehicles:

        merged = merge_intervals(
            intervals[vehicle]
        )

        active_minutes = sum(
            (end - start).total_seconds() / 60
            for start, end in merged
        )

        idle_minutes = (
            available_minutes - active_minutes
        )

        utilisation = (
            active_minutes / available_minutes
        ) * 100

        results.append({
            "vehicle_id": vehicle,
            "window_start": window_start.isoformat(),
            "window_end": window_end.isoformat(),
            "completed_trips": len(intervals[vehicle]),
            "available_minutes": round(available_minutes, 2),
            "active_minutes": round(active_minutes, 2),
            "idle_minutes": round(idle_minutes, 2),
            "utilisation_percentage": round(utilisation, 2)
        })

    return pd.DataFrame(results)


def main():

    df = pd.read_csv(SOURCE)

    if df.empty:
        raise ValueError("NO_LIFECYCLE_DATA")

    windows = pd.read_csv(
        OUTPUT / "event_time_windows.csv"
    )

    window_start = pd.to_datetime(
        windows["window_start"], utc=True
    ).min()

    window_end = pd.to_datetime(
        windows["window_end"], utc=True
    ).max()

    results = calculate_utilisation(
        df,
        window_start,
        window_end
    )

    if results.empty:
        raise ValueError("NO_VEHICLES_FOUND")

    results.to_csv(
        OUTPUT / "vehicle_utilisation.csv",
        index=False
    )

    assert results[
        "utilisation_percentage"
    ].between(0, 100).all()

    assert (
        results["active_minutes"] >= 0
    ).all()

    assert (
        results["idle_minutes"] >= 0
    ).all()

    assert results["vehicle_id"].is_unique

    assert (
        (
            results["active_minutes"]
            + results["idle_minutes"]
            - results["available_minutes"]
        ).abs() < 0.02
    ).all()

    report = [
        "=" * 62,
        "CITYPULSE - GCP REAL-TIME MOBILITY PLATFORM",
        "MISSION D - VEHICLE UTILISATION ANALYTICS",
        "=" * 62,
        f"Observation Start : {window_start}",
        f"Observation End   : {window_end}",
        f"Total Vehicles    : {len(results)}",
        "-" * 62
    ]

    for _, row in results.head(5).iterrows():

        report.extend([
            f"Vehicle ID          : {row['vehicle_id']}",
            f"Completed Trips     : {row['completed_trips']}",
            f"Available Minutes   : {row['available_minutes']}",
            f"Active Minutes      : {row['active_minutes']}",
            f"Idle Minutes        : {row['idle_minutes']}",
            f"Utilisation         : {row['utilisation_percentage']}%",
            "-" * 62
        ])

    average = results[
        "utilisation_percentage"
    ].mean()

    report.extend([
        f"Average Utilisation : {average:.2f}%",
        "=" * 62,
        "Utilisation Range Check      : PASSED",
        "Active Time Validation       : PASSED",
        "Idle Time Validation         : PASSED",
        "Vehicle Uniqueness           : PASSED",
        "Time Reconciliation          : PASSED",
        "=" * 62,
        "ALL 5 UTILISATION CHECKS PASSED",
        "=" * 62
    ])

    result = "\n".join(report)

    print(result)

    (EVIDENCE / "08_Vehicle_Utilisation.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
