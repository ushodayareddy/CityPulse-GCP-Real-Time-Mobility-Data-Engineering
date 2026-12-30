import json
import sqlite3
import time

from pathlib import Path
from datetime import datetime, timezone
from collections import Counter

ROOT = Path(__file__).resolve().parents[1]

TOPICS = ROOT / "data/streaming/topics"
PROCESSED = ROOT / "data/streaming/processed"
DEAD = ROOT / "data/streaming/dead_letter"
EVIDENCE = ROOT / "Evidence/Ushodaya"

for folder in [PROCESSED, DEAD, EVIDENCE]:
    folder.mkdir(parents=True, exist_ok=True)

DATABASE = PROCESSED / "consumer.sqlite3"

TOPIC_TYPES = {
    "trip-status-topic": "TRIP_STATUS",
    "gps-events-topic": "GPS",
    "payment-events-topic": "PAYMENT"
}

VALID_STATUSES = {
    "BOOKED",
    "DRIVER_ASSIGNED",
    "ARRIVED",
    "STARTED",
    "COMPLETED",
    "CANCELLED"
}


def validate(event, expected_type):

    if not isinstance(event, dict):
        raise ValueError("INVALID_EVENT_STRUCTURE")

    for field in [
        "event_id",
        "event_type",
        "event_time",
        "publish_time",
        "schema_version",
        "payload"
    ]:
        if field not in event or event[field] is None:
            raise ValueError("MISSING_" + field.upper())

    if not isinstance(event["event_id"], str) or not event["event_id"].strip():
        raise ValueError("INVALID_EVENT_ID")

    if event["schema_version"] != "1.0":
        raise ValueError("UNSUPPORTED_SCHEMA_VERSION")

    if event["event_type"] != expected_type:
        raise ValueError("INCORRECT_TOPIC")

    for field in ["event_time", "publish_time"]:
        timestamp = datetime.fromisoformat(event[field])
        if timestamp.tzinfo is None:
            raise ValueError("MISSING_TIMEZONE")

    payload = event["payload"]

    if not isinstance(payload, dict):
        raise ValueError("INVALID_PAYLOAD")

    if not payload.get("trip_id"):
        raise ValueError("MISSING_TRIP_ID")

    if expected_type == "GPS":

        lat = float(payload["latitude"])
        lon = float(payload["longitude"])
        speed = float(payload["speed_kmph"])

        if not -90 <= lat <= 90:
            raise ValueError("INVALID_LATITUDE")

        if not -180 <= lon <= 180:
            raise ValueError("INVALID_LONGITUDE")

        if not 0 <= speed <= 250:
            raise ValueError("INVALID_SPEED")

        if not payload.get("vehicle_id"):
            raise ValueError("MISSING_VEHICLE_ID")

    elif expected_type == "TRIP_STATUS":

        if payload.get("trip_status") not in VALID_STATUSES:
            raise ValueError("INVALID_TRIP_STATUS")

    elif expected_type == "PAYMENT":

        if not payload.get("payment_id"):
            raise ValueError("MISSING_PAYMENT_ID")

        amount = float(payload["amount"])

        if not 0 <= amount < float("inf"):
            raise ValueError("INVALID_PAYMENT_AMOUNT")


def main():

    stats = Counter()

    conn = sqlite3.connect(DATABASE)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY,
            event_type TEXT,
            event_json TEXT,
            processing_time TEXT
        )
    """)

    conn.commit()

    for topic, expected_type in TOPIC_TYPES.items():

        file = TOPICS / f"{topic}.jsonl"

        if not file.exists():
            raise FileNotFoundError(file)

        with file.open(encoding="utf-8") as source:

            for line in source:

                stats["received"] += 1

                try:
                    event = json.loads(line)

                    validate(event, expected_type)

                except (ValueError, KeyError, TypeError, OverflowError) as error:

                    rejected = {
                        "topic": topic,
                        "reason": str(error),
                        "raw_message": line.strip(),
                        "rejected_at": datetime.now(
                            timezone.utc
                        ).isoformat()
                    }

                    with (DEAD / "rejected.jsonl").open(
                        "a", encoding="utf-8"
                    ) as output:
                        output.write(json.dumps(rejected) + "\n")

                    stats["rejected"] += 1

                    continue

                for attempt in range(3):

                    try:

                        processing_time = datetime.now(
                            timezone.utc
                        ).isoformat()

                        event["processing_time"] = processing_time

                        with conn:

                            cursor = conn.execute("""
                                INSERT INTO processed_events
                                VALUES (?, ?, ?, ?)
                                ON CONFLICT(event_id) DO NOTHING
                            """, (
                                event["event_id"],
                                event["event_type"],
                                json.dumps(event),
                                processing_time
                            ))

                        if cursor.rowcount == 1:
                            stats["accepted"] += 1
                            stats[expected_type] += 1
                        else:
                            stats["duplicates"] += 1

                        stats["acknowledged"] += 1

                        break

                    except sqlite3.OperationalError:

                        if attempt == 2:
                            raise

                        stats["retries"] += 1
                        time.sleep(0.2 * (attempt + 1))

    total_stored = conn.execute("""
        SELECT COUNT(*) FROM processed_events
    """).fetchone()[0]

    output_file = PROCESSED / "processed_events.jsonl"

    with output_file.open("w", encoding="utf-8") as output:

        for row in conn.execute("""
            SELECT event_json
            FROM processed_events
            ORDER BY rowid
        """):
            output.write(row[0] + "\n")

    conn.close()

    assert stats["received"] == (
        stats["accepted"]
        + stats["duplicates"]
        + stats["rejected"]
    )

    report = [
        "=" * 58,
        "CITYPULSE - GCP REAL-TIME MOBILITY PLATFORM",
        "MISSION B - PUB/SUB CONSUMER SIMULATION",
        "=" * 58,
        f"Messages Received      : {stats['received']}",
        f"New Events Accepted    : {stats['accepted']}",
        f"Trip Status Events     : {stats['TRIP_STATUS']}",
        f"GPS Events             : {stats['GPS']}",
        f"Payment Events         : {stats['PAYMENT']}",
        f"Duplicates Skipped     : {stats['duplicates']}",
        f"Dead Letter Messages   : {stats['rejected']}",
        f"Retry Attempts         : {stats['retries']}",
        f"Acknowledged Messages  : {stats['acknowledged']}",
        f"Total Stored Events    : {total_stored}",
        "-" * 58,
        "Message Accounting     : PASSED",
        "Consumer Execution     : SUCCESS",
        "=" * 58
    ]

    result = "\n".join(report)

    print(result)

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%d_%H%M%S_%f")

    evidence_file = EVIDENCE / f"02_Consumer_{timestamp}.txt"

    evidence_file.write_text(
        result + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
