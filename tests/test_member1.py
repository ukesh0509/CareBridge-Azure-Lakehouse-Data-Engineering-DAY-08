"""Verification tests for Member 1 deliverables (Storage, Data & Security)."""

from __future__ import annotations

import csv
import json
import tempfile
import unittest
from pathlib import Path

from src.security import AccessDeniedError, SecurityManager
from src.storage import ADLSGen2Lakehouse


class TestSyntheticDatasets(unittest.TestCase):
    RAW_DIR = Path("data/raw")

    def test_all_seven_files_exist_and_meet_scale(self) -> None:
        expected = [
            "patients.csv",
            "appointments.csv",
            "visits.csv",
            "billing.csv",
            "payments.csv",
            "clinics.csv",
            "cdc_changes.json",
        ]
        for fname in expected:
            self.assertTrue((self.RAW_DIR / fname).exists(), f"Missing {fname}")

        with (self.RAW_DIR / "appointments.csv").open(encoding="utf-8") as f:
            self.assertGreaterEqual(sum(1 for _ in csv.DictReader(f)), 15000)
        with (self.RAW_DIR / "visits.csv").open(encoding="utf-8") as f:
            self.assertGreaterEqual(sum(1 for _ in csv.DictReader(f)), 10000)
        with (self.RAW_DIR / "billing.csv").open(encoding="utf-8") as f:
            self.assertGreaterEqual(sum(1 for _ in csv.DictReader(f)), 5000)
        with (self.RAW_DIR / "payments.csv").open(encoding="utf-8") as f:
            self.assertGreaterEqual(sum(1 for _ in csv.DictReader(f)), 5000)

        cdc = json.loads((self.RAW_DIR / "cdc_changes.json").read_text(encoding="utf-8"))
        ops = {e["operation"] for e in cdc}
        self.assertEqual(ops, {"INSERT", "UPDATE", "DELETE"})


class TestADLSGen2Storage(unittest.TestCase):
    def test_zones_landing_and_checksum(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            lh = ADLSGen2Lakehouse(tmp)
            zones = lh.initialize_zones()
            for key in ("bronze", "silver", "gold", "quarantine", "metadata"):
                self.assertTrue(zones[key].exists())

            rec = lh.land_raw_file(
                "data/raw/clinics.csv",
                source_name="clinics",
                source_identity="MASTER_FACILITY_REGISTRY",
                ingest_date="2026-12-29",
                batch_id="batch_test_001",
            )
            self.assertIn("source=clinics/ingest_date=2026-12-29/batch_id=batch_test_001", rec.landing_path)
            self.assertTrue(lh.verify_checksum("batch_test_001"))


class TestSecurityGovernance(unittest.TestCase):
    def test_rbac_and_pii_masking(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            audit_path = Path(tmp) / "security_audit.jsonl"
            sec = SecurityManager(audit_log_path=audit_path)

            with self.assertRaises(AccessDeniedError):
                sec.check_access("analytics_reader", "landing/raw", action="read")

            sample = [
                {
                    "patient_id": "PAT-00001",
                    "full_name": "Aarav Sharma",
                    "date_of_birth": "1988-04-12",
                    "city": "Bengaluru",
                }
            ]
            masked = sec.project_for_role("analytics_reader", "curated/gold", sample, exclude_pii=False)
            self.assertTrue(masked[0]["full_name"].startswith("REDACTED_"))
            self.assertEqual(masked[0]["date_of_birth"], "1988-**-**")

            excluded = sec.project_for_role("analytics_reader", "curated/gold", sample, exclude_pii=True)
            self.assertNotIn("full_name", excluded[0])
            self.assertNotIn("date_of_birth", excluded[0])

            etl = sec.project_for_role("transformation_engineer", "landing/raw", sample)
            self.assertEqual(etl[0]["full_name"], "Aarav Sharma")
            self.assertTrue(audit_path.exists())


if __name__ == "__main__":
    unittest.main()
