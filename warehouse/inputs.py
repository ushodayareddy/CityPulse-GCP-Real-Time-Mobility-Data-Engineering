"""Read the agreed source headers without type inference or destructive cleanup."""
import csv
import json
from itertools import islice
from pathlib import Path

import pyarrow as pa

CSV_HEADERS = {
    "trips": "trip_id booking_id rider_id driver_id vehicle_id pickup_zone drop_zone "
             "booking_time trip_start_time trip_end_time trip_status expected_fare booking_channel",
    "payments": "payment_id trip_id payment_time amount payment_status payment_method transaction_reference",
    "vehicles": "vehicle_id vehicle_type capacity service_zone active_flag",
    "drivers": "driver_id driver_type home_zone active_flag",
    "service_incidents": "incident_id trip_id incident_time incident_type severity resolution_status resolution_time",
}


def _rows(path, source):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        if source not in CSV_HEADERS:
            for line in handle:
                yield line.rstrip("\r\n")
            return
        reader = csv.DictReader(handle)
        missing = set(CSV_HEADERS[source].split()) - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name} missing columns: {sorted(missing)}")
        for row in reader:
            if None in row:
                raise ValueError(f"{path.name} extra columns at line {reader.line_num}")
            yield json.dumps(row)


def land(con, source_dir: Path, processed_events: Path | None):
    files = {name: source_dir / f"{name}.csv" for name in CSV_HEADERS}
    files.update({name: source_dir / f"{name}.json" for name in ("gps_events", "stream_events")})
    if processed_events is not None:
        files["processed_events"] = processed_events

    raw_events = 0
    for source, path in files.items():
        reader = _rows(path, source)
        offset = 0
        while True:
            chunk = list(islice(reader, 20000))
            if not chunk:
                break
            incoming = pa.table({"row_no": range(offset + 1, offset + len(chunk) + 1), "body": chunk})
            con.register("incoming", incoming)
            con.execute("""
                INSERT INTO raw.arrivals
                SELECT run_id, batch_id, ?, row_no, now(), body FROM incoming CROSS JOIN settings
            """, [source])
            con.unregister("incoming")
            offset += len(chunk)
        if source == "stream_events":
            raw_events = offset
        if source == "processed_events" and raw_events and not offset:
            raise ValueError("Empty processed feed cannot replace a nonempty raw stream")
        if not offset and source == "trips":
            raise ValueError("Empty trips file cannot publish revenue")
