import csv, json, shutil, sys, tempfile, unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from src.member3_contract import FIELDS, preflight, read_rows, write_rows, prepare_demo

class ContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.root=Path(self.tmp.name)
        self.raw=self.root/"raw"; self.raw.mkdir()
        rows={
            "clinics":[["CLN-001","Clinic","City","Region","Y"]],
            "patients":[["PAT-1","Synthetic Name","1980-01-01","City","2024-01-01","EHR_SQL","2024-01-01 00:00:00"]],
            "appointments":[["A1","PAT-1","CLN-001","2025/01/01 09:00","completed","Web","2025-01-02 00:00:00"],["A2","","CLN-999","2025-01-01 09:00:00","Completed","Web","2025-01-02 00:00:00"]],
            "visits":[["V1","A1","PAT-1","CLN-001","2025-01-01 09:00:00","Outpatient","Completed"],["V2","A2","PAT-1","CLN-001","2025-01-01 09:00:00","Outpatient","Completed"]],
            "billing":[["B1","V1","2025-01-01","100.00","10.00","-100.00","Paid","2025-01-02 00:00:00"],["B2","V2","2025-01-01","100.00","10.00","90.00","Paid","2025-01-02 00:00:00"]],
            "payments":[["P1","B1","2025-01-04 00:00:00","90.00","Success","R1"],["P2","B2","2025-01-04 00:00:00","90.00","Success","R2"]],
        }
        for name,values in rows.items(): write_rows(self.raw,name,[dict(zip(FIELDS[name],v)) for v in values])
    def tearDown(self): self.tmp.cleanup()
    def test_contract_counts(self):
        self.assertEqual(preflight(self.raw)["appointments"]["rows"],2)
    def test_renamed_field_blocked(self):
        p=self.raw/"appointments.csv"; p.write_text(p.read_text().replace("appointment_datetime","appointment_time",1))
        with self.assertRaisesRegex(ValueError,"SCHEMA_DRIFT"): preflight(self.raw)
    def test_bad_width_blocked(self):
        p=self.raw/"billing.csv"
        with p.open("a") as f: f.write("too,few\n")
        with self.assertRaisesRegex(ValueError,"SCHEMA_DRIFT"): preflight(self.raw)
    def test_optional_evolution_explicit(self):
        rows=read_rows(self.raw,"appointments")
        for r in rows:r["source_note"]="test"
        write_rows(self.raw,"appointments",rows,FIELDS["appointments"]+["source_note"])
        with self.assertRaisesRegex(ValueError,"SCHEMA_DRIFT"): preflight(self.raw)
        self.assertEqual(preflight(self.raw,True)["appointments"]["ignored_optional_columns"],["source_note"])
    def test_corrected_withdrawal_cascade_and_arithmetic(self):
        before=preflight(self.raw); out=self.root/"corrected"
        events=prepare_demo(self.raw,out)
        self.assertEqual(len(events),5)
        self.assertEqual(read_rows(out,"billing")[0]["net_amount"],"90.00")
        self.assertEqual(len(read_rows(out,"payments")),1)
        self.assertEqual(preflight(self.raw),before)
        self.assertTrue(json.loads((out/"correction_audit.json").read_text())["source_unchanged"])
    def test_destination_protection(self):
        for p in (self.raw,self.root,self.raw/"out"):
            with self.assertRaises(ValueError): prepare_demo(self.raw,p)
    def test_existing_correction_protected(self):
        out=self.root/"out"; prepare_demo(self.raw,out)
        with self.assertRaises(ValueError):prepare_demo(self.raw,out)

if __name__=="__main__": unittest.main(verbosity=2)
