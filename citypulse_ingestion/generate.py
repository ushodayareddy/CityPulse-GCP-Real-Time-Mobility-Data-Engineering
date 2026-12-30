"""Deterministic synthetic sources. Run from repository root."""
import argparse
import csv
import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

ZONES = ["Central", "North", "South", "East", "West", "Airport"]
BASE = datetime(2026, 12, 1, tzinfo=timezone.utc)
FILES = ("trips.csv", "gps_events.json", "payments.csv", "vehicles.csv",
         "drivers.csv", "service_incidents.csv", "stream_events.json")

def ts(value):
    return value.isoformat(timespec="seconds").replace("+00:00", "Z")

def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

def write_json(path, rows):
    """JSON Lines regardless of filename suffix, in the shared contract."""
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for row in rows:
            f.write(json.dumps(row,separators=(",", ":"),ensure_ascii=False,allow_nan=False)+"\n")

def generate(folder, count=25000, seed=909):
    if count < 100:
        raise ValueError("Use at least 100 trips")
    folder.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    vehicles = [dict(vehicle_id=f"VEH{i:06}", vehicle_type=["AUTO","CAB","VAN","EV"][i%4],
                     capacity=[3,4,6,4][i%4], service_zone=ZONES[i%6], active_flag="true")
                for i in range(1, 501)]
    drivers = [dict(driver_id=f"DRV{i:06}", driver_type=["FULL_TIME","PART_TIME"][i%2],
                    home_zone=ZONES[i%6], active_flag="true") for i in range(1, 751)]
    trips, gps, payments, incidents, events = [], [], [], [], []
    for i in range(1, count+1):
        trip = f"TRIP{i:06}"
        booking = BASE + timedelta(seconds=rng.randrange(7*86400))
        vehicle = vehicles[(i-1)%len(vehicles)]
        driver = drivers[(i-1)%len(drivers)]
        zone = vehicle["service_zone"]
        assigned = booking + timedelta(seconds=15+rng.randrange(65))
        arrived = assigned + timedelta(minutes=2+rng.randrange(9))
        start = arrived + timedelta(seconds=30+rng.randrange(150))
        end = start + timedelta(minutes=5+rng.randrange(46))
        cancelled = i%10 == 0
        fare_cents = 0 if cancelled else (9000+rng.randrange(55001))
        t = dict(trip_id=trip, booking_id=f"BOOK{i:06}", rider_id=f"RID{(i-1)%8000+1:06}",
                 driver_id=driver["driver_id"], vehicle_id=vehicle["vehicle_id"],
                 pickup_zone=zone, drop_zone=rng.choice(ZONES), booking_time=ts(booking),
                 trip_start_time="" if cancelled else ts(start), trip_end_time="" if cancelled else ts(end),
                 trip_status="CANCELLED" if cancelled else "COMPLETED",
                 booking_channel=["APP","WEB","AGENT"][i%3], expected_fare=f"{fare_cents/100:.2f}")
        trips.append(t)
        def envelope(event_id, kind, when, payload):
            delay = 5+rng.randrange(115)
            events.append(dict(event_id=event_id, event_type=kind, event_time=ts(when),
                               publish_time=ts(when+timedelta(seconds=delay)), schema_version="1.0", payload=payload))
        common = {k:t[k] for k in ("trip_id","booking_id","rider_id","driver_id","vehicle_id",
                                  "pickup_zone","drop_zone","booking_channel","expected_fare")}
        timeline = [("BOOKED", booking), ("DRIVER_ASSIGNED", assigned)]
        if cancelled:
            if i%20 == 0:
                timeline.append(("ARRIVED", arrived))
                timeline.append(("CANCELLED", arrived+timedelta(seconds=45)))
            else:
                timeline.append(("CANCELLED", assigned+timedelta(seconds=45)))
        else:
            timeline.extend([("ARRIVED", arrived), ("STARTED", start), ("COMPLETED", end)])
        for j,(state,when) in enumerate(timeline,1):
            envelope(f"EVT{len(events)+1:06}", "TRIP_STATUS", when,
                     dict(common, trip_status=state, source_sequence=j))
        if not cancelled:
            for j in range(3):
                when=start+(end-start)*(j+1)/4
                g=dict(event_id=f"EVT{len(events)+1:06}", trip_id=trip, vehicle_id=t["vehicle_id"],
                       event_time=ts(when), latitude=round(17.30+rng.random()*0.22,6),
                       longitude=round(78.30+rng.random()*0.30,6), speed_kmph=round(rng.uniform(0,85),2),
                       heading=rng.randrange(360), device_id=f"DEVICE-{t['vehicle_id']}", schema_version="1.0")
                gps.append(g)
                envelope(g["event_id"],"GPS",when,g)
            # Deterministic unpaid, partial and overpaid examples. No duplicate/orphan in baseline.
            if i%23 != 0:
                cents = fare_cents//2 if i%37==0 else fare_cents+1000 if i%53==0 else fare_cents
                when=end+timedelta(seconds=rng.randrange(30,900))
                p=dict(payment_id=f"PAY{i:06}",trip_id=trip,payment_time=ts(when),
                       amount=f"{cents/100:.2f}",payment_status="SUCCESS",
                       payment_method=["UPI","CARD","CASH"][i%3],transaction_reference=f"REF{i:06}")
                payments.append(p)
                envelope(f"EVT{len(events)+1:06}", "PAYMENT", when, p)
        if i%8 == 0:
            when=assigned+timedelta(seconds=10)
            resolved=i%24!=0
            incidents.append(dict(incident_id=f"INC{i:06}",trip_id=trip,incident_time=ts(when),
                                  incident_type=["TRAFFIC","VEHICLE","SERVICE"][i%3],
                                  severity=["LOW","MEDIUM","HIGH"][i%3],
                                  resolution_status="RESOLVED" if resolved else "OPEN",
                                  resolution_time=ts(when+timedelta(minutes=10+i%90)) if resolved else ""))
    # Publish order (not event-time order), so ordinary out-of-order arrivals are natural.
    events.sort(key=lambda x:(x["publish_time"],x["event_id"]))
    tables=dict(zip(FILES,(trips,gps,payments,vehicles,drivers,incidents,events)))
    for name,rows in tables.items():
        (write_csv if name.endswith(".csv") else write_json)(folder/name,rows)
    return {name:{"records":len(rows),"bytes":(folder/name).stat().st_size,
                  "sha256":hashlib.sha256((folder/name).read_bytes()).hexdigest()}
            for name,rows in tables.items()}

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--output",type=Path,default=Path("data/source"))
    p.add_argument("--trips",type=int,default=25000)
    args=p.parse_args()
    if args.output.exists() and any(args.output.iterdir()):
        p.error("Output must be empty; raw arrivals must not be overwritten.")
    result=generate(args.output,args.trips)
    for name,v in result.items():
        print(f"{name:24} {v['records']:>9,} rows   SHA256 {v['sha256']}")
    manifest=args.output.parent/"citypulse_source_manifest.json"
    manifest.write_text(json.dumps({"seed":909,"synthetic":True,"datasets":result},indent=2)+"\n",encoding="utf-8")
    print(f"TOTAL: {sum(v['records'] for v in result.values()):,} records; manifest: {manifest}")
if __name__=="__main__":
    main()
