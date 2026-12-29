"""Real pytest suite for SCD Type 2 invariants, history & point-in-time lookups."""

from __future__ import annotations

import json
from pathlib import Path

from src.cdc_processor import process_cdc_batch
from src.change_tracker import ChangeTracker
from src.scd_type2 import (
    OPEN_EFFECTIVE_TO,
    load_clinic_baseline_from_csv,
    load_patient_baseline_from_csv,
)


def _run_real_scd2():
    pdim = load_patient_baseline_from_csv("data/raw/patients.csv")
    cdim = load_clinic_baseline_from_csv("data/raw/clinics.csv")
    trk = ChangeTracker()
    cdc = json.loads(Path("data/raw/cdc_changes.json").read_text(encoding="utf-8"))
    process_cdc_batch(events=cdc, patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="scd2_pytest")
    return pdim, cdim, trk


# Scenario 8: SCD Type 2 historical version creation
def test_scd2_version_creation_and_effective_windows() -> None:
    pdim, cdim, _ = _run_real_scd2()
    hist_12 = pdim.get_history("PAT-00012")
    assert len(hist_12) == 3
    assert hist_12[0]["effective_to"] == hist_12[1]["effective_from"]
    assert hist_12[1]["effective_to"] == hist_12[2]["effective_from"]
    assert hist_12[0]["current_flag"] == "N"
    assert hist_12[1]["current_flag"] == "N"
    assert hist_12[2]["current_flag"] == "Y"
    assert hist_12[2]["effective_to"] == OPEN_EFFECTIVE_TO

    # Clinics SCD2 (CLN-001..CLN-003 renamed to Hub; CLN-012 stays inactive)
    cln1 = cdim.get_history("CLN-001")
    assert len(cln1) == 2
    assert cln1[0]["clinic_name"] == "CareBridge Indiranagar" and cln1[0]["current_flag"] == "N"
    assert cln1[1]["clinic_name"] == "CareBridge Indiranagar Hub" and cln1[1]["current_flag"] == "Y"
    cln12 = cdim.get_current("CLN-012")
    assert cln12 is not None and cln12["active_flag"] == "N"


# Scenario 9: Exactly one current record per business key & zero date-range violations
def test_exactly_one_current_record_and_valid_ranges() -> None:
    pdim, cdim, _ = _run_real_scd2()
    p_inv = pdim.validate_invariants()
    c_inv = cdim.validate_invariants()
    assert p_inv["all_valid"] is True
    assert p_inv["duplicate_current_keys"] == []
    assert p_inv["invalid_effective_ranges"] == []
    assert p_inv["overlapping_windows"] == []
    assert p_inv["gap_windows"] == []
    assert p_inv["total_versions"] == 5139
    assert p_inv["current_all"] == 5020
    assert p_inv["current_active"] == 5015
    assert p_inv["current_deleted"] == 5

    assert c_inv["all_valid"] is True
    assert c_inv["total_versions"] == 15
    assert c_inv["current_all"] == 12
    assert c_inv["current_active"] == 12  # none soft-deleted via CDC
    assert sum(1 for r in cdim.get_all_current() if r["active_flag"] == "Y") == 11  # CLN-012 active_flag='N'


# Scenario 10: Reprocessing an unchanged record does NOT create a new version
def test_unchanged_record_creates_no_spurious_version() -> None:
    pdim, _, trk = _run_real_scd2()
    for pid in ("PAT-00021", "PAT-00022", "PAT-00029"):
        hist = pdim.get_history(pid)
        assert len(hist) == 1
        assert hist[0]["current_flag"] == "Y"
    statuses = trk.summarize_statuses()
    assert statuses["SKIPPED_NO_CHANGE"] == 3


# Point-in-time historical lookup
def test_point_in_time_historical_lookup() -> None:
    pdim, _, _ = _run_real_scd2()
    assert pdim.lookup_as_of("PAT-00012", "2023-02-14 00:00:00")["city"] == "Mumbai"
    assert pdim.lookup_as_of("PAT-00012", "2023-03-01 00:00:00")["city"] == "Kolkata"
    assert pdim.lookup_as_of("PAT-00012", "2026-06-16 00:00:00")["city"] == "Bhubaneswar"
    assert pdim.lookup_as_of("PAT-00007", "2026-06-16 00:00:00")["city"] == "Ahmedabad"
    assert pdim.lookup_as_of("PAT-00031", "2026-06-01 00:00:00")["is_deleted"] == 0
    assert pdim.lookup_as_of("PAT-00031", "2026-06-16 00:00:00")["is_deleted"] == 1
