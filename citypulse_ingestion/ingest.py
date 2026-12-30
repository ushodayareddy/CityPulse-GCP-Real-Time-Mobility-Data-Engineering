"""Local Cloud Storage adapter. Raw files are immutable; curated and rejects are traceable."""
import argparse
import csv
import hashlib
import io
import json
import math
import os
import re
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from .validation import EXPECTED, validate_event

MAX_BYTES=256*1024*1024
def now(): return datetime.now(timezone.utc).isoformat(timespec="seconds")
def sha(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda:f.read(1024*1024),b""): h.update(chunk)
    return h.hexdigest()
def atomic(path,write):
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,name=tempfile.mkstemp(dir=path.parent,prefix=".tmp-")
    try:
        with os.fdopen(fd,"wb") as file:
            write(file); file.flush(); os.fsync(file.fileno())
        os.replace(name,path)
    finally:
        if os.path.exists(name): os.unlink(name)
def json_file(path,value):
    atomic(path,lambda f:f.write((json.dumps(value,indent=2,allow_nan=False)+"\n").encode()))
def parse(path):
    name=path.name
    if path.stat().st_size>MAX_BYTES: raise ValueError("FILE_TOO_LARGE")
    if name.endswith(".csv"):
        with path.open(encoding="utf-8-sig",newline="") as f:
            reader=csv.DictReader(f,strict=True)
            if reader.fieldnames!=EXPECTED[name]: raise ValueError("SCHEMA_DRIFT")
            for row in reader:
                if None in row or any(v is None for v in row.values()):
                    yield row,["RAGGED_CSV_ROW"]
                else: yield row,[]
    else:
        def invalid_constant(value): raise ValueError("NON_FINITE_JSON")
        def finite_float(value):
            number=float(value)
            if not math.isfinite(number): raise ValueError("NON_FINITE_JSON")
            return number
        with path.open("rb") as f:
            for line in f:
                try:
                    row=json.loads(line.decode("utf-8"),parse_constant=invalid_constant,parse_float=finite_float)
                except (ValueError, UnicodeError, RecursionError):
                    yield {"malformed_line":line.decode("utf-8",errors="replace").rstrip("\r\n")},["MALFORMED_JSON_LINE"]
                    continue
                yield row,[]

def clean_json(value):
    # Keep invalid nonfinite values auditable without emitting invalid JSON.
    if type(value) is float and not math.isfinite(value): return str(value)
    if isinstance(value,dict): return {str(k):clean_json(v) for k,v in value.items()}
    if isinstance(value,list): return [clean_json(v) for v in value]
    return value
def write_curated(path,name,rows):
    def writer(f):
        if name.endswith(".json"):
            for row in rows:
                f.write((json.dumps(row,ensure_ascii=False,allow_nan=False,separators=(",",":"))+"\n").encode())
        else:
            out=io.StringIO(newline="")
            w=csv.DictWriter(out,fieldnames=EXPECTED[name],extrasaction="ignore",lineterminator="\n")
            w.writeheader(); w.writerows(rows)
            f.write(out.getvalue().encode())
    atomic(path,writer)
def batch_path(root,zone,name,date,batch):
    return root/zone/f"source={Path(name).stem}"/f"ingestion_date={date}"/f"batch_id={batch}"
def ingest(landing,root,date,batch,strict=False):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}",batch): raise ValueError("Invalid batch ID")
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}",date): raise ValueError("Invalid ingestion date")
    datetime.strptime(date,"%Y-%m-%d")
    if strict:
        for name in EXPECTED:
            if not (landing/name).is_file() or (landing/name).is_symlink():
                raise FileNotFoundError(landing/name)
    results=[]
    for name in EXPECTED:
        path=landing/name
        if not path.is_file() or path.is_symlink():
            if strict: raise FileNotFoundError(path)
            continue
        rawdir=batch_path(root,"raw",name,date,batch); raw=rawdir/name
        rawdir.mkdir(parents=True,exist_ok=True)
        checksum=sha(path)
        # Exclusive raw creation: never silently replace a previously landed object.
        if raw.exists():
            if sha(raw)!=checksum: raise ValueError(f"Immutable raw conflict: {name}, {batch}")
        else:
            try:
                with raw.open("xb") as sink,path.open("rb") as source:
                    shutil.copyfileobj(source,sink); sink.flush(); os.fsync(sink.fileno())
            except FileExistsError:
                if sha(raw)!=checksum: raise
        if sha(raw)!=checksum: raise ValueError(f"Raw checksum mismatch: {name}")
        audit=rawdir/"object_audit.json"
        if audit.exists():
            saved=json.loads(audit.read_text(encoding="utf-8"))
            if saved["sha256"]!=checksum: raise ValueError("Audit checksum conflict")
            if any(not (root/info["path"]).is_file() or sha(root/info["path"]) != info["sha256"] for info in saved["artifacts"]):
                raise ValueError("Committed artifact missing or altered; investigate before replay")
            results.append(dict(saved,replay="SKIPPED_ALREADY_PROCESSED"))
            print(f"SKIP {name} – committed checksum matches")
            continue
        accepted=[]; rejected=[]; source_rows=0; parse_failure=None
        try:
            for i,(row,errors) in enumerate(parse(raw),1):
                source_rows+=1
                reasons=errors or validate_event(name,row)
                if reasons:
                    rejected.append({"source":name,"row_number":i,"reason_codes":reasons,"record":clean_json(row)})
                else: accepted.append(row)
        except (ValueError,UnicodeError,csv.Error,OverflowError,RecursionError) as exc:
            # Entire object cannot be parsed reliably. Preserve bytes in immutable raw.
            reason= str(exc) if str(exc) in {"FILE_TOO_LARGE","SCHEMA_DRIFT","JSON_ARRAY_REQUIRED","NON_FINITE_JSON"} else "MALFORMED_FILE"
            parse_failure=reason
            source_rows=None; accepted=[]; rejected=[{"source":name,"row_number":None,"reason_codes":[reason],"record":None}]
        for r in rejected:
            r.update(raw_object=raw.relative_to(root).as_posix(),batch_id=batch,quarantined_at=now())
        curated=batch_path(root,"curated",name,date,batch)/name
        quarantine=batch_path(root,"quarantine",name,date,batch)/"rejected.json"
        dlq=batch_path(root,"dead_letter",name,date,batch)/"messages.json"
        write_curated(curated,name,accepted)
        json_file(quarantine,rejected)
        # A permanent validation failure is not blindly retried. Only stream/GPS failures enter simulated DLQ.
        if name in {"gps_events.json","stream_events.json"}: json_file(dlq,rejected)
        artifacts=[curated,quarantine]+([dlq] if name in {"gps_events.json","stream_events.json"} else [])
        meta={"source":name,"object_id":raw.relative_to(root).as_posix(),"sha256":checksum,
              "bytes":raw.stat().st_size,"ingestion_date":date,"batch_id":batch,
              "ingested_at":now(),"state":"QUARANTINED_OBJECT" if parse_failure else "PROCESSED_WITH_REJECTIONS" if rejected else "PROCESSED",
              "source_rows":source_rows,"accepted_records":len(accepted),"rejected_records":None if parse_failure else len(rejected),
              "rejected_objects":1 if parse_failure else 0,"artifacts":[{"path":p.relative_to(root).as_posix(),"sha256":sha(p)} for p in artifacts]}
        json_file(audit,meta); results.append(meta)
        print(f"{meta['state']:26} {name:24} accepted={len(accepted):,} rejected={len(rejected):,}")
    if not results: raise ValueError("No supported source objects found")
    return results
def main():
    p=argparse.ArgumentParser(); p.add_argument("--landing",type=Path,default=Path("data/source"))
    p.add_argument("--storage",type=Path,default=Path("citypulse_runtime/storage"))
    p.add_argument("--date",default=datetime.now(timezone.utc).date().isoformat())
    p.add_argument("--batch",required=True); p.add_argument("--require-all",action="store_true")
    a=p.parse_args()
    records=ingest(a.landing,a.storage,a.date,a.batch,a.require_all)
    json_file(a.storage.parent/"audits"/f"{a.date}_{a.batch}_latest.json",records)
    print(f"Newly accepted {sum(r['accepted_records'] for r in records if not r.get('replay')):,} records")
    print(f"Accepted {sum(r['accepted_records'] for r in records):,} records; rejected {sum(r['rejected_records'] or 0 for r in records):,} records; quarantined objects {sum(r['rejected_objects'] for r in records)}")
if __name__=="__main__": main()
