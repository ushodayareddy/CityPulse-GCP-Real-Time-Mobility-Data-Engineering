"""Verify supplied dataset identity, counts and business-key integrity."""
import argparse
import csv
import json
from pathlib import Path
from .ingest import sha
from .validation import EXPECTED

def verify(landing,manifest_path):
    manifest=json.loads(manifest_path.read_text(encoding="utf-8"))["datasets"]
    if set(manifest)!=set(EXPECTED): raise ValueError("Manifest must declare exactly seven expected sources")
    identifiers={}; trips=set(); vehicles=set(); drivers=set()
    for name,key in [("trips.csv","trip_id"),("vehicles.csv","vehicle_id"),("drivers.csv","driver_id"),
                     ("payments.csv","payment_id"),("service_incidents.csv","incident_id"),
                     ("gps_events.json","event_id"),("stream_events.json","event_id")]:
        p=landing/name; m=manifest[name]
        if p.stat().st_size!=m["bytes"] or sha(p)!=m["sha256"]: raise ValueError("Checksum or size mismatch: "+name)
        if name.endswith(".csv"):
            with p.open(encoding="utf-8",newline="") as f: rows=list(csv.DictReader(f))
        else:
            with p.open(encoding="utf-8") as f: rows=[json.loads(line) for line in f]
        if len(rows)!=m["records"]: raise ValueError("Row count mismatch: "+name)
        keys={r[key] for r in rows}
        if len(keys)!=len(rows) or "" in keys: raise ValueError("Invalid or duplicate key: "+name)
        identifiers[name]=keys
        if name=="trips.csv": trips=keys; trip_rows=rows
        if name=="vehicles.csv": vehicles=keys
        if name=="drivers.csv": drivers=keys
        if name in ("payments.csv","service_incidents.csv","gps_events.json"):
            if any(r["trip_id"] not in trips for r in rows): raise ValueError("Orphan trip: "+name)
        if name=="gps_events.json" and any(r["vehicle_id"] not in vehicles for r in rows): raise ValueError("Orphan vehicle")
        if name=="stream_events.json":
            if any(r["payload"]["trip_id"] not in trips for r in rows): raise ValueError("Orphan stream trip")
            if {r["event_id"] for r in rows if r["event_type"]=="GPS"}!=identifiers["gps_events.json"]: raise ValueError("GPS envelope mismatch")
            if {r["payload"]["payment_id"] for r in rows if r["event_type"]=="PAYMENT"}!=identifiers["payments.csv"]: raise ValueError("Payment envelope mismatch")
        print(f"PASS {name:24} {len(rows):>9,} unique keys; SHA-256 verified")
    if any(r["driver_id"] not in drivers or r["vehicle_id"] not in vehicles for r in trip_rows): raise ValueError("Orphan driver/vehicle in trips")
    print("PASS source cross-reference checks and stream/file key equivalence")
def main():
    p=argparse.ArgumentParser(); p.add_argument("--landing",type=Path,default=Path("data/source")); p.add_argument("--manifest",type=Path,default=Path("data/citypulse_source_manifest.json")); a=p.parse_args(); verify(a.landing,a.manifest)
if __name__=="__main__": main()
