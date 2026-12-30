import json

from pathlib import Path
from datetime import timedelta
from collections import Counter

from streaming.event_windows import (
    parse_time,
    get_window,
    ALLOWED_LATENESS
)

ROOT = Path(__file__).resolve().parents[1]

STREAM = ROOT / "data/streaming"
OUTPUT = ROOT / "outputs"
EVIDENCE = ROOT / "Evidence/Ushodaya"

OUTPUT.mkdir(parents=True, exist_ok=True)
EVIDENCE.mkdir(parents=True, exist_ok=True)


def read_jsonl(path):

    if not path.exists():
        return []

    with path.open(encoding="utf-8") as file:

        return [
            json.loads(line)
            for line in file
            if line.strip()
        ]


def generate_alerts(metrics):

    alerts = []

    rules = [
        (
            "max_latency_seconds",
            120,
            "HIGH_EVENT_LATENCY",
            "WARNING"
        ),
        (
            "late_events",
            0,
            "LATE_EVENTS_DETECTED",
            "WARNING"
        ),
        (
            "backlog",
            100,
            "HIGH_MESSAGE_BACKLOG",
            "CRITICAL"
        ),
        (
            "invalid_lifecycle_events",
            0,
            "INVALID_TRIP_LIFECYCLE",
            "CRITICAL"
        ),
        (
            "dead_letter_messages",
            0,
            "DEAD_LETTER_MESSAGES",
            "WARNING"
        ),
        (
            "freshness_seconds",
            900,
            "STALE_DATA",
            "CRITICAL"
        ),
        (
            "failed_jobs",
            0,
            "PIPELINE_FAILURE",
            "CRITICAL"
        )
    ]

    for metric, threshold, name, severity in rules:

        if metrics[metric] > threshold:

            alerts.append({
                "alert_name": name,
                "severity": severity,
                "metric": metric,
                "observed_value": metrics[metric],
                "threshold": threshold,
                "status": "OPEN"
            })

    return alerts


def collect_metrics(events, reference_time=None):

    if not events:
        raise ValueError("NO_EVENTS_AVAILABLE")

    event_types = Counter(
        event["event_type"] for event in events
    )

    latencies = []

    late_count = 0

    for event in events:

        event_time = parse_time(event["event_time"])

        published = parse_time(event["publish_time"])

        latency = (
            published - event_time
        ).total_seconds()

        latencies.append(latency)

        _, window_end = get_window(event_time)

        if published > window_end + ALLOWED_LATENESS:
            late_count += 1

    latest_publish = max(
        parse_time(event["publish_time"])
        for event in events
    )

    latest_event = max(
        parse_time(event["event_time"])
        for event in events
    )

    if reference_time is None:
        reference_time = latest_publish

    freshness = max(
        0,
        (reference_time - latest_event).total_seconds()
    )

    dead_letters = read_jsonl(
        STREAM / "dead_letter/rejected.jsonl"
    )

    invalid_file = OUTPUT / "invalid_lifecycle_events.json"

    invalid_events = []

    if invalid_file.exists():

        invalid_events = json.loads(
            invalid_file.read_text(encoding="utf-8")
        )

    processed_ids = {
        event["event_id"] for event in events
    }

    published_ids = set()

    for file in (STREAM / "topics").glob("*.jsonl"):

        with file.open(encoding="utf-8") as source:

            for line in source:

                try:

                    message = json.loads(line)

                    if isinstance(message, dict):
                        event_id = message.get("event_id")

                        if isinstance(event_id, str):
                            published_ids.add(event_id)

                except json.JSONDecodeError:
                    continue

    rejected_ids = set()

    for rejected in dead_letters:

        try:

            raw = json.loads(
                rejected.get("raw_message", "")
            )

            if isinstance(raw, dict):
                event_id = raw.get("event_id")

                if isinstance(event_id, str):
                    rejected_ids.add(event_id)

        except (ValueError, TypeError):
            continue

    backlog = len(
        published_ids - processed_ids - rejected_ids
    )

    return {
        "total_events": len(events),
        "unique_events": len(processed_ids),
        "trip_events": event_types["TRIP_STATUS"],
        "gps_events": event_types["GPS"],
        "payment_events": event_types["PAYMENT"],
        "late_events": late_count,
        "max_latency_seconds": max(latencies),
        "average_latency_seconds": round(
            sum(latencies) / len(latencies), 2
        ),
        "freshness_seconds": freshness,
        "backlog": backlog,
        "dead_letter_messages": len(dead_letters),
        "invalid_lifecycle_events": len(invalid_events),
        "failed_jobs": 0,
        "reference_time": reference_time.isoformat()
    }


def main():

    events = read_jsonl(
        STREAM / "processed/processed_events.jsonl"
    )

    metrics = collect_metrics(events)

    alerts = generate_alerts(metrics)

    status = "HEALTHY"

    if alerts:
        status = "WARNING"

    if any(
        alert["severity"] == "CRITICAL"
        for alert in alerts
    ):
        status = "CRITICAL"

    report = [
        "=" * 62,
        "CITYPULSE - GOOGLE CLOUD MONITORING SIMULATION",
        "ADVANCED EXTENSION I - OBSERVABILITY",
        "=" * 62,
        "Execution Mode : Local Historical Replay",
        "-" * 62
    ]

    for key, value in metrics.items():

        label = key.replace("_", " ").title()

        report.append(
            f"{label:<32} : {value}"
        )

    report.extend([
        "-" * 62,
        f"Total Alerts                     : {len(alerts)}",
        f"Monitoring Status                : {status}",
        "=" * 62
    ])

    result = "\n".join(report)

    print(result)

    (OUTPUT / "monitoring_metrics.json").write_text(
        json.dumps(metrics, indent=4),
        encoding="utf-8"
    )

    (OUTPUT / "monitoring_alerts.json").write_text(
        json.dumps(alerts, indent=4),
        encoding="utf-8"
    )

    (EVIDENCE / "10_Cloud_Monitoring.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
