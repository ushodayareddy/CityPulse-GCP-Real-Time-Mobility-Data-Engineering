"""Decision-only local IAM demonstration, plus observed CSV byte-scan estimate."""
import argparse
import csv
import json
from pathlib import Path

def allowed(policy,role,resource,action):
    return action in policy["roles"].get(role,{}).get(resource,[])
def cost_experiment(landing,output):
    source=landing/"trips.csv"
    output.mkdir(parents=True,exist_ok=True)
    partition=output/"trip_partitions"
    partition.mkdir(exist_ok=True)
    handles={}; paths={}
    try:
        with source.open(encoding="utf-8-sig",newline="") as f:
            reader=csv.DictReader(f)
            for row in reader:
                day=row["booking_time"][:10]
                if day not in handles:
                    path=partition/f"booking_date={day}.csv"; paths[day]=path
                    h=path.open("w",encoding="utf-8",newline="")
                    w=csv.DictWriter(h,fieldnames=reader.fieldnames,lineterminator="\n")
                    w.writeheader(); handles[day]=(h,w)
                handles[day][1].writerow(row)
    finally:
        for h,_ in handles.values(): h.close()
    sizes={day:p.stat().st_size for day,p in sorted(paths.items())}
    selected=sorted(sizes)[0]; broad=sum(sizes.values()); narrow=sizes[selected]
    # Both scenarios assume SELECT *; estimate uncompressed data-file bytes, not BigQuery billing.
    result={"method":"actual uncompressed CSV partition file sizes; SELECT * estimate, not BigQuery measured billing",
            "partition_key":"DATE(booking_time)","selected_date":selected,"partition_bytes":sizes,
            "broad_scan_bytes":broad,"partition_filtered_bytes":narrow,"estimated_reduction_pct":round(100*(1-narrow/broad),2)}
    (output/"cost_comparison.json").write_text(json.dumps(result,indent=2)+"\n",encoding="utf-8")
    return result
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--landing",type=Path,default=Path("data/source"))
    p.add_argument("--output",type=Path,default=Path("citypulse_runtime/governance"))
    a=p.parse_args()
    policy=json.loads(Path("governance/iam_policy.json").read_text())
    cases=[("ingestion","raw","create",True),("processing","curated","read",True),
           ("processing","refined","update",True),("analytics","approved_mart","read",True),
           ("analytics","raw","read",False),("analytics","raw","update",False),
           ("analytics","refined","update",False),("analytics","approved_mart","update",False),
           ("ingestion","raw","delete",False),("unknown","approved_mart","read",False)]
    results=[]
    for role,res,action,expected in cases:
        value=allowed(policy,role,res,action); assert value==expected
        print(f"PASS {role:10} {action:7} {res:15} => {'ALLOW' if value else 'DENY'}")
        results.append({"role":role,"resource":res,"action":action,"decision":"ALLOW" if value else "DENY"})
    a.output.mkdir(parents=True,exist_ok=True)
    (a.output/"iam_decisions.json").write_text(json.dumps(results,indent=2)+"\n",encoding="utf-8")
    r=cost_experiment(a.landing,a.output)
    print(f"Broad scan: {r['broad_scan_bytes']:,} bytes")
    print(f"Partition scan ({r['selected_date']}): {r['partition_filtered_bytes']:,} bytes")
    print(f"Estimated scan reduction: {r['estimated_reduction_pct']}% (not measured BigQuery billing)")
if __name__=="__main__": main()
