import copy
import json
import tempfile
import unittest
from pathlib import Path
from citypulse_ingestion.generate import generate,write_json
from citypulse_ingestion.ingest import ingest,batch_path,sha
from citypulse_ingestion.validation import validate_event
from citypulse_ingestion.governance import allowed,cost_experiment

class CityPulseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory()
        cls.root=Path(cls.tmp.name)
        cls.manifest=generate(cls.root/"landing",120)
        cls.landing=cls.root/"landing"
        cls.gps=json.loads((cls.landing/"gps_events.json").read_text().splitlines()[0])
        cls.stream=[json.loads(line) for line in (cls.landing/"stream_events.json").read_text().splitlines()]
    @classmethod
    def tearDownClass(cls): cls.tmp.cleanup()
    def test_deterministic(self):
        self.assertEqual(self.manifest,generate(self.root/"repeat",120))
    def test_team_contract(self):
        import csv
        with (self.landing/"trips.csv").open(encoding="utf-8") as f:
            row=next(csv.DictReader(f))
        self.assertEqual(row["trip_id"],"TRIP000001")
        self.assertEqual(row["vehicle_id"],"VEH000001")
        self.assertEqual(row["driver_id"],"DRV000001")
        self.assertEqual(row["rider_id"],"RID000001")
        self.assertIn("expected_fare",row)
        self.assertNotIn("fare_amount",row)
        self.assertEqual({e["event_type"] for e in self.stream},{"TRIP_STATUS","GPS","PAYMENT"})
        self.assertTrue(all(e["schema_version"]=="1.0" for e in self.stream))
        self.assertTrue(all(e["event_id"].startswith("EVT") and len(e["event_id"])==9 for e in self.stream))
        self.assertEqual(len({e["event_id"] for e in self.stream}),len(self.stream))
    def test_gps_valid(self): self.assertEqual(validate_event("gps_events.json",self.gps),[])
    def test_gps_ranges(self):
        for field,value,code in [("latitude",91,"INVALID_LATITUDE"),("longitude",-181,"INVALID_LONGITUDE"),("speed_kmph",-1,"INVALID_SPEED"),("heading",360,"INVALID_HEADING")]:
            with self.subTest(field=field):
                self.assertIn(code,validate_event("gps_events.json",dict(self.gps,**{field:value})))
    def test_invalid_types(self):
        for key,value in [("latitude","17.4"),("heading",True),("speed_kmph",float("nan")),("event_time","not-a-date"),("trip_id",""),("schema_version",2)]:
            with self.subTest(key=key): self.assertTrue(validate_event("gps_events.json",dict(self.gps,**{key:value})))
    def test_missing_field(self):
        g=dict(self.gps); del g["event_id"]
        self.assertIn("MISSING_FIELD:event_id",validate_event("gps_events.json",g))
    def test_unsupported_type(self):
        s=dict(self.stream[0],event_type=["BOOKED"])
        self.assertIn("UNSUPPORTED_EVENT_TYPE",validate_event("stream_events.json",s))
    def test_lifecycle_contract(self):
        s=copy.deepcopy(next(e for e in self.stream if e["event_type"]=="TRIP_STATUS" and e["payload"]["trip_status"]=="BOOKED"))
        self.assertEqual(validate_event("stream_events.json",s),[])
        s["payload"]["trip_status"]="UNKNOWN"
        self.assertIn("INVALID_TRIP_STATUS",validate_event("stream_events.json",s))
    def test_gps_envelope(self):
        s=copy.deepcopy(next(e for e in self.stream if e["event_type"]=="GPS"))
        self.assertEqual(validate_event("stream_events.json",s),[])
        s["payload"]["event_time"]="2026-11-30T00:00:00Z"
        self.assertIn("PAYLOAD_EVENT_TIME_MISMATCH",validate_event("stream_events.json",s))
    def test_ingestion_and_replay(self):
        root=self.root/"full"
        first=ingest(self.landing,root,"2026-12-30","baseline",True)
        self.assertEqual(len(first),7)
        self.assertEqual(sum(i["accepted_records"] for i in first),sum(v["records"] for v in self.manifest.values()))
        self.assertTrue(all(i["rejected_records"]==0 for i in first))
        second=ingest(self.landing,root,"2026-12-30","baseline",True)
        self.assertTrue(all(i["replay"]=="SKIPPED_ALREADY_PROCESSED" for i in second))
    def test_poison_mixed(self):
        folder=self.root/"mixed_landing"; folder.mkdir()
        write_json(folder/"gps_events.json",[dict(self.gps,latitude=91),self.gps])
        root=self.root/"mixed"
        result=ingest(folder,root,"2026-12-30","batch")[0]
        self.assertEqual((result["accepted_records"],result["rejected_records"]),(1,1))
        dlq=batch_path(root,"dead_letter","gps_events.json","2026-12-30","batch")/"messages.json"
        self.assertEqual(json.loads(dlq.read_text())[0]["reason_codes"],["INVALID_LATITUDE"])
        self.assertEqual(sha(folder/"gps_events.json"), result["sha256"])
    def test_malformed_file(self):
        folder=self.root/"bad_landing"; folder.mkdir()
        (folder/"stream_events.json").write_text("[{\n"+json.dumps(self.stream[0])+"\n")
        result=ingest(folder,self.root/"bad","2026-12-30","batch")[0]
        self.assertEqual(result["state"],"PROCESSED_WITH_REJECTIONS")
        self.assertEqual(result["rejected_objects"],0)
        self.assertEqual(result["source_rows"],2)
        self.assertEqual(result["accepted_records"],1)
        self.assertEqual(result["rejected_records"],1)
    def test_immutable_conflict(self):
        folder=self.root/"immutable_landing"; folder.mkdir()
        write_json(folder/"gps_events.json",[self.gps])
        root=self.root/"immutable"
        first=ingest(folder,root,"2026-12-30","batch")[0]
        write_json(folder/"gps_events.json",[dict(self.gps,latitude=0)])
        with self.assertRaisesRegex(ValueError,"Immutable raw conflict"):
            ingest(folder,root,"2026-12-30","batch")
        self.assertEqual(first["sha256"],sha(root/first["object_id"]))
    def test_tampered_curated(self):
        root=self.root/"tamper"; first=ingest(self.landing,root,"2026-12-30","batch",True)[0]
        (root/first["artifacts"][0]["path"]).write_text("changed")
        with self.assertRaisesRegex(ValueError,"Committed artifact"):
            ingest(self.landing,root,"2026-12-30","batch")
    def test_iam_boundary(self):
        policy=json.loads(Path("governance/iam_policy.json").read_text())
        self.assertTrue(allowed(policy,"analytics","approved_mart","read"))
        for action in ("read","update","delete","create"):
            self.assertFalse(allowed(policy,"analytics","raw",action))
        self.assertFalse(allowed(policy,"unknown","approved_mart","read"))
    def test_partition_cost(self):
        result=cost_experiment(self.landing,self.root/"cost")
        self.assertLess(result["partition_filtered_bytes"],result["broad_scan_bytes"])
        self.assertGreater(result["estimated_reduction_pct"],0)
if __name__=="__main__": unittest.main()
