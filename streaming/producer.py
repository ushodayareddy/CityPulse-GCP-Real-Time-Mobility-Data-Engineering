import json
from pathlib import Path
from collections import Counter

ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "data/source/stream_events.json"
TOPIC_DIR = ROOT / "data/streaming/topics"
EVIDENCE = ROOT / "Evidence/Ushodaya"

TOPIC_DIR.mkdir(parents=True, exist_ok=True)
EVIDENCE.mkdir(parents=True, exist_ok=True)

TOPICS = {
    "TRIP_STATUS": "trip-status-topic",
    "GPS": "gps-events-topic",
    "PAYMENT": "payment-events-topic"
}


def generate_sample_events():
    events = []

    statuses = [
        "BOOKED",
        "DRIVER_ASSIGNED",
        "ARRIVED",
        "STARTED",
        "COMPLETED"
    ]

    for i, status in enumerate(statuses):
        events.append({
            "event_id": f"EVT{i+1:06d}",
            "event_type": "TRIP_STATUS",
            "event_time": f"2026-12-30T10:{i*3:02d}:00Z",
            "publish_time": f"2026-12-30T10:{i*3:02d}:05Z",
            "schema_version": "1.0",
            "payload": {
                "trip_id": "TRIP000001",
                "driver_id": "DRV000001",
                "vehicle_id": "VEH000001",
                "trip_status": status,
                "pickup_zone": "ZONE_A",
                "source_sequence": i + 1
            }
        })

    for i in range(10):
        events.append({
            "event_id": f"EVT{i+6:06d}",
            "event_type": "GPS",
            "event_time": f"2026-12-30T10:{i:02d}:00Z",
            "publish_time": f"2026-12-30T10:{i:02d}:03Z",
            "schema_version": "1.0",
            "payload": {
                "trip_id": "TRIP000001",
                "vehicle_id": "VEH000001",
                "latitude": round(17.385 + i * 0.001, 6),
                "longitude": round(78.486 + i * 0.001, 6),
                "speed_kmph": 30 + i,
                "heading": 90,
                "device_id": "DEV000001"
            }
        })

    events.append({
        "event_id": "EVT000016",
        "event_type": "PAYMENT",
        "event_time": "2026-12-30T10:13:00Z",
        "publish_time": "2026-12-30T10:13:05Z",
        "schema_version": "1.0",
        "payload": {
            "payment_id": "PAY000001",
            "trip_id": "TRIP000001",
            "amount": 450.00,
            "payment_status": "SUCCESS",
            "payment_method": "UPI",
            "transaction_reference": "TXN000001"
        }
    })

    return sorted(events, key=lambda e: e["publish_time"])


def publish_events(events):
    counts = Counter()

    files = {
        topic: (TOPIC_DIR / f"{topic}.jsonl").open(
            "w", encoding="utf-8"
        )
        for topic in TOPICS.values()
    }

    try:
        for event in events:
            topic = TOPICS.get(event["event_type"])

            if topic is None:
                raise ValueError(
                    f"Unsupported event type: {event['event_type']}"
                )

            files[topic].write(json.dumps(event) + "\n")
            counts[topic] += 1
    finally:
        for file in files.values():
            file.close()

    return counts


def main():
    events = generate_sample_events()

    counts = publish_events(events)

    assert sum(counts.values()) == len(events)
    assert len(counts) == 3

    report = [
        "=" * 60,
        "CITYPULSE - GCP REAL-TIME MOBILITY PLATFORM",
        "MISSION B - PUB/SUB PRODUCER SIMULATION",
        "=" * 60,
        "Execution Mode : Local GCP Simulation",
        "Data Source    : Synthetic Test Events",
        "Schema Version : 1.0",
        "-" * 60
    ]

    for topic in TOPICS.values():
        report.append(
            f"{topic:<30} {counts[topic]:>5} events"
        )

    report.extend([
        "-" * 60,
        f"Total Topics Created : {len(counts)}",
        f"Total Events Published : {sum(counts.values())}",
        "Topic Routing : PASSED",
        "Event Count Validation : PASSED",
        "Producer Execution : SUCCESS",
        "=" * 60
    ])

    result = "\n".join(report)

    print(result)

    (EVIDENCE / "01_PubSub_Producer.txt").write_text(
        result + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
