from pathlib import Path
import argparse,sys
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from src.member3_contract import prepare_demo,preflight,read_rows,write_rows,FIELDS

p=argparse.ArgumentParser()
p.add_argument("--input",default="data/raw")
p.add_argument("--output",required=True)
p.add_argument("--scenario",choices=["corrected","schema-drift","schema-evolution"],default="corrected")
a=p.parse_args()
if a.scenario=="corrected":
    actions=prepare_demo(a.input,a.output)
    print("SOURCE UNCHANGED; correction actions:",len(actions))
    for action in actions: print(action)
else:
    src=Path(a.input).resolve(); out=Path(a.output).resolve(); preflight(src)
    if out==src or out in src.parents or src in out.parents or (out.exists() and any(out.iterdir())):
        raise ValueError("Use a separate empty output directory")
    out.mkdir(parents=True,exist_ok=True)
    for name,fields in FIELDS.items():
        rows=read_rows(src,name); fields=fields.copy()
        if name=="appointments":
            if a.scenario=="schema-drift":
                fields[fields.index("appointment_datetime")]="appointment_time"
                for r in rows: r["appointment_time"]=r.pop("appointment_datetime")
            else:
                fields+=["source_note"]
                for r in rows: r["source_note"]="optional metadata"
        write_rows(out,name,rows,fields)
    print("SCENARIO CREATED:",a.scenario)
