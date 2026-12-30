"""Mandatory poison-message drill and checksum replay. Runs in isolated runtime."""
import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from .generate import write_json
from .ingest import ingest,batch_path

def main():
    source=Path("data/source/gps_events.json")
    with source.open(encoding="utf-8") as f: valid=json.loads(next(f))
    poison=copy.deepcopy(valid); poison.update(event_id="EVT999991",latitude=95)
    invalid_speed=copy.deepcopy(valid); invalid_speed.update(event_id="EVT999992",speed_kmph=-1)
    with TemporaryDirectory() as tmp:
        base=Path(tmp); landing=base/"landing"; landing.mkdir()
        write_json(landing/"gps_events.json",[poison,valid,invalid_speed])
        root=base/"storage"
        result=ingest(landing,root,"2026-12-30","poison")[0]
        assert result["accepted_records"]==1 and result["rejected_records"]==2
        rejects=json.loads((batch_path(root,"dead_letter","gps_events.json","2026-12-30","poison")/"messages.json").read_text())
        assert {"INVALID_LATITUDE","INVALID_SPEED"}=={r["reason_codes"][0] for r in rejects}
        print("PASS poison coordinates and speed: valid event continued; two rejected events saved to quarantine + DLQ")
        replay=ingest(landing,root,"2026-12-30","poison")[0]
        assert replay["replay"]=="SKIPPED_ALREADY_PROCESSED"
        print("PASS exact raw object replay: already processed batch skipped")
        malformed_bytes='{"bad":\n'+json.dumps(valid)+"\n"
        (landing/"gps_events.json").write_text(malformed_bytes,encoding="utf-8")
        malformed=ingest(landing,root,"2026-12-30","malformed")[0]
        assert malformed["accepted_records"]==1 and malformed["rejected_records"]==1 and malformed["source_rows"]==2
        assert (batch_path(root,"raw","gps_events.json","2026-12-30","malformed")/"gps_events.json").read_text()==malformed_bytes
        print("PASS malformed JSON line: raw object preserved; reason-coded DLQ written; valid line continued")
        try:
            ingest(landing,root,"2026-12-30","poison")
        except ValueError as e:
            assert "Immutable raw conflict" in str(e)
            print("PASS changed input under same batch rejected; previous raw bytes preserved")
        else: raise AssertionError("Expected immutable raw conflict")
    print("All ingestion failure checks PASS. Team B/D/E own message replay, lifecycle, lateness & warehouse/payment drills.")
if __name__=="__main__": main()
