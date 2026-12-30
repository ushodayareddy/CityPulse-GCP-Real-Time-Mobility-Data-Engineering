import json

from pathlib import Path
from streaming.producer import publish_events

ROOT = Path(__file__).resolve().parents[1]

SOURCE = ROOT / "data/source/stream_events.json"
EVIDENCE = ROOT / "Evidence/Ushodaya"

EVIDENCE.mkdir(parents=True, exist_ok=True)


def read_events():

    with SOURCE.open(encoding="utf-8") as file:

        for line in file:

            if line.strip():
                yield json.loads(line)


def main():

    if not SOURCE.exists():
        raise FileNotFoundError(SOURCE)

    counts = publish_events(read_events())

    total = sum(counts.values())

    assert total == 210272
    assert counts["trip-status-topic"] == 121250
    assert counts["gps-events-topic"] == 67500
    assert counts["payment-events-topic"] == 21522

    report = [
        "=" * 65,
        "CITYPULSE - FULL DATASET STREAMING PRODUCER",
        "=" * 65,
        "Execution Mode     : FULL",
        "Source             : stream_events.json",
        "-" * 65,
        f"Trip Status Events : {counts['trip-status-topic']:,}",
        f"GPS Events         : {counts['gps-events-topic']:,}",
        f"Payment Events     : {counts['payment-events-topic']:,}",
        "-" * 65,
        f"Total Published    : {total:,}",
        "Topic Routing      : PASSED",
        "Source Counts      : PASSED",
        "Producer Status    : SUCCESS",
        "=" * 65
    ]

    result = "\n".join(report)

    print(result)

    (EVIDENCE / "14_Full_Dataset_Producer.txt").write_text(
        result + "\n",
        encoding="utf-8"
    )


if __name__ == "__main__":
    main()
