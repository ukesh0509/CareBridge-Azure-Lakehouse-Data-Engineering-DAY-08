"""CareBridge batch snapshot contract; no Spark required for preflight."""
import csv
import hashlib
import json
from pathlib import Path
from decimal import Decimal
from datetime import datetime

FIELDS = {
    "clinics": "clinic_id clinic_name city region active_flag",
    "patients": "patient_id full_name date_of_birth city registration_date source_system updated_at",
    "appointments": "appointment_id patient_id clinic_id appointment_datetime appointment_status booking_channel updated_at",
    "visits": "visit_id appointment_id patient_id clinic_id visit_datetime visit_type visit_status",
    "billing": "bill_id visit_id bill_date gross_amount discount_amount net_amount bill_status updated_at",
    "payments": "payment_id bill_id payment_datetime payment_amount payment_status payment_reference",
}
FIELDS = {k:v.split() for k,v in FIELDS.items()}
KEY = {k:v[0] for k,v in FIELDS.items()}
MONEY = {"billing":["gross_amount","discount_amount","net_amount"], "payments":["payment_amount"]}
DATES = {"patients":["date_of_birth","registration_date"],"billing":["bill_date"]}
TIMES = {"patients":["updated_at"],"appointments":["appointment_datetime","updated_at"],"visits":["visit_datetime"],"billing":["updated_at"],"payments":["payment_datetime"]}
STATUS = {"clinics":{"active_flag":["Y","N"]},"patients":{"source_system":["EHR_SQL","CLINIC_CSV","PARTNER_API"]},"appointments":{"appointment_status":["COMPLETED","CANCELLED","NO_SHOW","SCHEDULED"],"booking_channel":["WEB","MOBILE_APP","WALK_IN","CALL_CENTER","PARTNER_PORTAL"]},"visits":{"visit_status":["COMPLETED","CANCELLED","IN_PROGRESS"],"visit_type":["OUTPATIENT","FOLLOW_UP","DIAGNOSTIC","TELEHEALTH","PREVENTIVE"]},"billing":{"bill_status":["PAID","PENDING","PARTIALLY_PAID","ADJUSTED"]},"payments":{"payment_status":["SUCCESS","PENDING","FAILED"]}}
REFS = {"appointments":{"patient_id":"patients","clinic_id":"clinics"},"visits":{"appointment_id":"appointments","patient_id":"patients","clinic_id":"clinics"},"billing":{"visit_id":"visits"},"payments":{"bill_id":"billing"}}
PART = {"patients":"source_system","appointments":"appointment_month","visits":"visit_month","billing":"bill_month","payments":"payment_month"}
MONTH = {"appointments":"appointment_datetime","visits":"visit_datetime","billing":"bill_date","payments":"payment_datetime"}

def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def preflight(root, allow_source_note=False):
    root=Path(root)
    result={}
    for name, cols in FIELDS.items():
        p=root/(name+".csv")
        with p.open(encoding="utf-8-sig",newline="") as f:
            reader=csv.reader(f,strict=True); header=next(reader)
            expected=cols+["source_note"] if allow_source_note and name=="appointments" and header==cols+["source_note"] else cols
            if header != expected:
                raise ValueError(f"SCHEMA_DRIFT {name}: expected {cols}; actual {header}")
            count=0
            for i,row in enumerate(reader,2):
                if len(row)!=len(header):
                    raise ValueError(f"SCHEMA_DRIFT {name}: row {i} has {len(row)} fields; expected {len(header)}")
                count+=1
        result[name]={"file":p.name,"rows":count,"sha256":digest(p),"columns":header,"ignored_optional_columns":[c for c in header if c not in cols]}
    return result

def read_rows(root,name):
    with (Path(root)/(name+".csv")).open(encoding="utf-8-sig",newline="") as f:
        return list(csv.DictReader(f))

def write_rows(root,name,rows,fields=None):
    with (Path(root)/(name+".csv")).open("w",encoding="utf-8",newline="") as f:
        w=csv.DictWriter(f,fieldnames=fields or FIELDS[name]); w.writeheader(); w.writerows(rows)

def write_json(p,data):
    p=Path(p); p.parent.mkdir(parents=True,exist_ok=True)
    temp=p.with_suffix(p.suffix+".tmp"); temp.write_text(json.dumps(data,indent=2,default=str)+"\n",encoding="utf-8"); temp.replace(p)

def prepare_demo(source,dest):
    """Explicit synthetic source correction: withdraw unresolvable appointments,
    repair billing arithmetic using authoritative components. Never invent identities."""
    source=Path(source).resolve(); dest=Path(dest).resolve()
    if source==dest or source in dest.parents or dest in source.parents:
        raise ValueError("Use a separate correction folder, not the source or its ancestor")
    if dest.exists() and any(dest.iterdir()):
        raise ValueError("Correction destination must be empty; use a new folder")
    before=preflight(source); dest.mkdir(parents=True,exist_ok=True)
    raw={name:read_rows(source,name) for name in FIELDS}
    events=[]; available={}
    for name,rows in raw.items():
        output=[]
        for r in rows:
            broken=[c for c,parent in REFS.get(name,{}).items() if r[c].strip().upper() not in available[parent]]
            if broken:
                events.append({"dataset":name,"key":r[KEY[name]],"action":"withdraw_invalid_reference","fields":broken})
                continue
            if name=="billing":
                gross,discount,net=(Decimal(r[c]) for c in MONEY[name])
                if gross>=0 and 0<=discount<=gross and net!=gross-discount:
                    events.append({"dataset":name,"key":r[KEY[name]],"action":"correct_net_from_gross_minus_discount","before":str(net),"after":str(gross-discount)})
                    r=dict(r,net_amount=str(gross-discount))
            output.append(r)
        available[name]={r[KEY[name]].strip().upper() for r in output}; write_rows(dest,name,output)
    if preflight(source)!=before: raise RuntimeError("Original source changed")
    write_json(dest/"correction_audit.json",{"mode":"synthetic demo only","source_unchanged":True,"actions":events,"source_manifest":before,"corrected_manifest":preflight(dest)})
    return events
