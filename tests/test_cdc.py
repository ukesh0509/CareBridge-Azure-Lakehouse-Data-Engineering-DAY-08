"""Real pytest suite for CDC processing, ChangeTracker, DeltaMerge & billing corrections."""

from __future__ import annotations

import csv
import json
import tempfile
from decimal import Decimal
from pathlib import Path

from src.billing_corrections import process_billing_corrections, run_billing_corrections
from src.cdc_processor import process_cdc_batch, validate_cdc_event
from src.change_tracker import ChangeTracker
from src.delta_merge import DeltaMergeTable
from src.scd_type2 import SCDType2Dimension, load_clinic_baseline_from_csv, load_patient_baseline_from_csv


def _make_empty_patient_dim() -> SCDType2Dimension:
    return SCDType2Dimension(
        entity_name="patients",
        key_column="patient_id",
        sk_column="patient_sk",
        sk_prefix="PAT_SK",
        tracked_fields=["full_name", "date_of_birth", "city"],
        all_attr_fields=["full_name", "date_of_birth", "city", "registration_date", "source_system"],
    )


def _empty_clinic_dim() -> SCDType2Dimension:
    return SCDType2Dimension(
        entity_name="clinics",
        key_column="clinic_id",
        sk_column="clinic_sk",
        sk_prefix="CLN_SK",
        tracked_fields=["clinic_name", "city", "region", "active_flag"],
        all_attr_fields=["clinic_name", "city", "region", "active_flag"],
    )


# Scenario 1: New INSERT event
def test_new_insert_event() -> None:
    pdim, cdim, trk = _make_empty_patient_dim(), _empty_clinic_dim(), ChangeTracker()
    res = process_cdc_batch(
        events=[
            {
                "entity": "patients",
                "business_key": "PAT-09001",
                "operation": "INSERT",
                "source_sequence": 1,
                "event_timestamp": "2026-06-15T10:00:00Z",
                "payload": {
                    "patient_id": "PAT-09001",
                    "full_name": "Test Patient",
                    "date_of_birth": "1992-01-10",
                    "city": "Bengaluru",
                    "registration_date": "2026-06-15",
                    "source_system": "EHR_SQL",
                },
            }
        ],
        patients_dim=pdim,
        clinics_dim=cdim,
        tracker=trk,
        batch_id="b1",
    )
    assert res["status_counts"] == {"APPLIED_INSERT": 1}
    cur = pdim.get_current("PAT-09001")
    assert cur is not None and cur["city"] == "Bengaluru" and cur["version_num"] == 1 and cur["current_flag"] == "Y"


# Scenario 2: Existing record UPDATE
def test_existing_record_update() -> None:
    pdim, cdim, trk = _make_empty_patient_dim(), _empty_clinic_dim(), ChangeTracker()
    ev_ins = {
        "entity": "patients",
        "business_key": "PAT-09002",
        "operation": "INSERT",
        "source_sequence": 10,
        "event_timestamp": "2026-06-15T10:00:00Z",
        "payload": {"patient_id": "PAT-09002", "full_name": "Asha Rao", "date_of_birth": "1990-02-02", "city": "Pune", "registration_date": "2026-06-15", "source_system": "EHR_SQL"},
    }
    ev_upd = {
        "entity": "patients",
        "business_key": "PAT-09002",
        "operation": "UPDATE",
        "source_sequence": 11,
        "event_timestamp": "2026-06-15T11:00:00Z",
        "payload": {"patient_id": "PAT-09002", "full_name": "Asha Rao", "date_of_birth": "1990-02-02", "city": "Mumbai", "registration_date": "2026-06-15", "source_system": "PARTNER_API"},
    }
    process_cdc_batch(events=[ev_ins, ev_upd], patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="b2")
    hist = pdim.get_history("PAT-09002")
    assert len(hist) == 2
    assert hist[0]["city"] == "Pune" and hist[0]["current_flag"] == "N" and hist[0]["effective_to"] == "2026-06-15 11:00:00"
    assert hist[1]["city"] == "Mumbai" and hist[1]["current_flag"] == "Y"


# Scenario 3: DELETE operation (soft-delete tombstone)
def test_delete_soft_tombstone_preserves_history() -> None:
    pdim = load_patient_baseline_from_csv("data/raw/patients.csv")
    cdim = load_clinic_baseline_from_csv("data/raw/clinics.csv")
    trk = ChangeTracker()
    cdc = json.loads(Path("data/raw/cdc_changes.json").read_text(encoding="utf-8"))
    process_cdc_batch(events=cdc, patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="b_real")

    for pid in ("PAT-00031", "PAT-00032", "PAT-00033", "PAT-00034", "PAT-00035"):
        hist = pdim.get_history(pid)
        assert len(hist) >= 2
        assert hist[-1]["is_deleted"] == 1
        assert hist[-1]["current_flag"] == "Y"
        assert hist[-1]["delete_reason"] == "synthetic_erasure_request"
        assert hist[-2]["is_deleted"] == 0 and hist[-2]["current_flag"] == "N"


# Scenario 4 & 5: Duplicate CDC event delivery & replaying the exact same batch twice
def test_duplicate_delivery_and_idempotent_replay_via_delta_merge() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        pdim = load_patient_baseline_from_csv("data/raw/patients.csv")
        cdim = load_clinic_baseline_from_csv("data/raw/clinics.csv")
        trk = ChangeTracker(ledger_path=Path(tmp) / "tracker.jsonl")
        p_delta = DeltaMergeTable(Path(tmp) / "delta_patients", partition_col="current_flag")
        c_delta = DeltaMergeTable(Path(tmp) / "delta_clinics")
        cdc = json.loads(Path("data/raw/cdc_changes.json").read_text(encoding="utf-8"))

        run1 = process_cdc_batch(
            events=cdc, patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="run1",
            patients_delta=p_delta, clinics_delta=c_delta,
        )
        # Actual dataset has duplicate PAT-00006 seq=1026 -> exactly 1 skipped duplicate
        assert run1["status_counts"]["SKIPPED_DUPLICATE_EVENT"] == 1
        assert run1["status_counts"]["APPLIED_INSERT"] == 20
        assert run1["status_counts"]["APPLIED_UPDATE"] == 30
        assert run1["status_counts"]["APPLIED_SOFT_DELETE"] == 5
        assert run1["status_counts"]["REJECTED_OUT_OF_ORDER_STALE"] == 1
        assert run1["status_counts"]["SKIPPED_NO_CHANGE"] == 3

        rows_after_run1 = len(pdim.rows)
        # Reload ChangeTracker from disk to prove durable replay protection
        trk_reloaded = ChangeTracker(ledger_path=Path(tmp) / "tracker.jsonl")
        run2 = process_cdc_batch(
            events=cdc, patients_dim=pdim, clinics_dim=cdim, tracker=trk_reloaded, batch_id="run2_replay",
            patients_delta=p_delta, clinics_delta=c_delta,
        )
        assert run2["status_counts"] == {"SKIPPED_DUPLICATE_EVENT": 60}
        assert len(pdim.rows) == rows_after_run1
        # Verify Delta time-travel snapshot matches
        assert len(p_delta.read_version(0)) == rows_after_run1
        assert len(p_delta.read_version(1)) == rows_after_run1


# Scenario 6: Older source sequence arriving after newer sequence
def test_out_of_order_stale_sequence_rejected() -> None:
    pdim = load_patient_baseline_from_csv("data/raw/patients.csv")
    cdim = load_clinic_baseline_from_csv("data/raw/clinics.csv")
    trk = ChangeTracker()
    cdc = json.loads(Path("data/raw/cdc_changes.json").read_text(encoding="utf-8"))
    process_cdc_batch(events=cdc, patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="ooo_test")

    hist_007 = pdim.get_history("PAT-00007")
    cities = [r["city"] for r in hist_007]
    assert "LegacyCity" not in cities
    assert hist_007[-1]["city"] == "Ahmedabad"
    assert hist_007[-1]["last_source_sequence"] == 1027


# Scenario 7: Multiple updates for the same business key
def test_multiple_updates_same_business_key() -> None:
    pdim = load_patient_baseline_from_csv("data/raw/patients.csv")
    cdim = load_clinic_baseline_from_csv("data/raw/clinics.csv")
    trk = ChangeTracker()
    cdc = json.loads(Path("data/raw/cdc_changes.json").read_text(encoding="utf-8"))
    process_cdc_batch(events=cdc, patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="mv_test")

    assert [r["city"] for r in pdim.get_history("PAT-00012")] == ["Mumbai", "Kolkata", "Bhubaneswar"]
    assert [r["city"] for r in pdim.get_history("PAT-00019")] == ["Hyderabad", "Pune", "Chennai"]


# Scenario 11 & 12: Late billing correction & prevention of double-counted revenue
def test_late_billing_corrections_no_double_count() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        out_csv = Path(tmp) / "billing_correction_report.csv"
        summary = run_billing_corrections("data/raw/billing.csv", "data/raw/payments.csv", out_csv)
        assert summary["unique_valid_bills"] == 5995
        assert summary["quarantined_bills"] == 5
        assert summary["adjusted_bills_count"] == 150
        assert Decimal(summary["valid_original_net_total"]) == Decimal("23999938.62")
        assert Decimal(summary["valid_corrected_net_total"]) == Decimal("23895500.93")
        assert Decimal(summary["late_adjustment_net_delta"]) == Decimal("-104437.69")
        assert Decimal(summary["double_counting_prevented_amount"]) == Decimal("656507.74")
        assert summary["bills_shifted_to_overpaid"] == 103
        assert summary["reconciliation_equation_exact"] is True
        # Ensure corrected total is strictly LESS than naive raw sum
        assert Decimal(summary["valid_corrected_net_total"]) < Decimal(summary["raw_sum_net_inflated"])
        with out_csv.open(encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        assert len(rows) == 155  # 150 corrected + 5 quarantined

    # Targeted unit check proving replacement != addition
    sample_bills = [
        {"bill_id": "BILL-999001", "visit_id": "VST-1", "bill_date": "2026-01-01", "gross_amount": "1000.00", "discount_amount": "100.00", "net_amount": "900.00", "bill_status": "Paid", "updated_at": "2026-01-01 10:00:00"},
        {"bill_id": "BILL-999001", "visit_id": "VST-1", "bill_date": "2026-01-01", "gross_amount": "1000.00", "discount_amount": "250.00", "net_amount": "750.00", "bill_status": "Adjusted", "updated_at": "2026-01-04 10:00:00"},
    ]
    sample_pays = [{"payment_id": "PAY-1", "bill_id": "BILL-999001", "payment_datetime": "2026-01-02 10:00:00", "payment_amount": "900.00", "payment_status": "Success", "payment_reference": "REF-1"}]
    _, unit_sum = process_billing_corrections(sample_bills, sample_pays)
    assert unit_sum["valid_corrected_net_total"] == "750.00"  # NOT 1650.00!
    assert unit_sum["late_adjustment_net_delta"] == "-150.00"
    assert unit_sum["bills_shifted_to_overpaid"] == 1


# Scenario 13: Invalid business key
def test_invalid_business_key_rejected() -> None:
    pdim, cdim, trk = _make_empty_patient_dim(), _empty_clinic_dim(), ChangeTracker()
    bad_events = [
        {"entity": "patients", "business_key": "", "operation": "INSERT", "source_sequence": 1, "event_timestamp": "2026-06-15T10:00:00Z", "payload": {}},
        {"entity": "patients", "business_key": "BAD-KEY", "operation": "INSERT", "source_sequence": 2, "event_timestamp": "2026-06-15T10:00:00Z", "payload": {}},
        {"entity": "patients", "business_key": "PAT-00001", "operation": "UPDATE", "source_sequence": 3, "event_timestamp": "2026-06-15T10:00:00Z", "payload": {"patient_id": "PAT-00099"}},
    ]
    res = process_cdc_batch(events=bad_events, patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="bad_keys")
    assert res["status_counts"] == {"REJECTED_INVALID_BUSINESS_KEY": 3}
    assert len(pdim.rows) == 0


# Scenario 14: Missing or invalid event timestamp
def test_missing_or_invalid_timestamp_rejected() -> None:
    pdim, cdim, trk = _make_empty_patient_dim(), _empty_clinic_dim(), ChangeTracker()
    bad_ts = [
        {"entity": "patients", "business_key": "PAT-09010", "operation": "INSERT", "source_sequence": 1, "event_timestamp": "", "payload": {"patient_id": "PAT-09010"}},
        {"entity": "patients", "business_key": "PAT-09011", "operation": "INSERT", "source_sequence": 2, "event_timestamp": "not-a-timestamp", "payload": {"patient_id": "PAT-09011"}},
    ]
    res = process_cdc_batch(events=bad_ts, patients_dim=pdim, clinics_dim=cdim, tracker=trk, batch_id="bad_ts")
    assert res["status_counts"] == {"REJECTED_INVALID_TIMESTAMP": 2}
    assert len(pdim.rows) == 0
    ok, code, _ = validate_cdc_event(bad_ts[1])
    assert not ok and code == "REJECTED_INVALID_TIMESTAMP"
