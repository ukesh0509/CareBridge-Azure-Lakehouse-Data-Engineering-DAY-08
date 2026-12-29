"""CDC Event Processor & Historical Warehouse Orchestrator (Member 4, Mission D).

Reads `data/raw/cdc_changes.json`, validates business keys & timestamps,
enforces deterministic arrival/sequence ordering, prevents duplicate & replayed
writes via `ChangeTracker`, updates `dim_patients_scd2` and `dim_clinics_scd2`
through `SCDType2Dimension` + `DeltaMergeTable`, applies Member 1 PII masking
for exported analytics views, materializes DuckDB for `sql/historical_lookup.sql`,
and exports:
- `reports/cdc_execution_report.csv`
- `reports/scd_history.csv`

Does not modify `data/raw/` or any Member 1 / Member 3 files.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import duckdb

from src.billing_corrections import run_billing_corrections
from src.change_tracker import ChangeTracker, compute_event_id
from src.delta_merge import DeltaMergeTable
from src.scd_type2 import (
    SCDType2Dimension,
    export_scd_history_csv,
    load_clinic_baseline_from_csv,
    load_patient_baseline_from_csv,
    normalize_timestamp,
)
from src.security import SecurityManager
from src.storage import ADLSGen2Lakehouse, bootstrap_raw_lakehouse

DEFAULT_RAW_DIR = Path("data/raw")
DEFAULT_LAKEHOUSE_DIR = Path("data/lakehouse")
DEFAULT_REPORTS_DIR = Path("reports")
DEFAULT_DB_PATH = DEFAULT_LAKEHOUSE_DIR / "curated" / "gold" / "carebridge_member4_cdc.duckdb"

PATIENT_KEY_RE = re.compile(r"^PAT-\d{5}$")
CLINIC_KEY_RE = re.compile(r"^CLN-\d{3}$")


def validate_cdc_event(event: dict[str, Any]) -> tuple[bool, str, str]:
    """Validate entity, business key format, payload match, operation & event_timestamp.

    Returns (is_valid, status_code, reason).
    """
    entity = str(event.get("entity") or "").strip().lower()
    bk = str(event.get("business_key") or "").strip()
    op = str(event.get("operation") or "").strip().upper()
    ts_raw = event.get("event_timestamp")
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}

    if entity not in {"patients", "clinics"}:
        return False, "REJECTED_UNKNOWN_ENTITY", f"Unsupported entity: {entity!r}"

    if not bk:
        return False, "REJECTED_INVALID_BUSINESS_KEY", "Missing or empty business_key."

    if entity == "patients":
        if not PATIENT_KEY_RE.match(bk):
            return False, "REJECTED_INVALID_BUSINESS_KEY", f"Patient key '{bk}' does not match PAT-#####."
        payload_key = payload.get("patient_id")
        if payload_key is not None and str(payload_key).strip() != bk:
            return False, "REJECTED_INVALID_BUSINESS_KEY", f"Payload patient_id '{payload_key}' != business_key '{bk}'."
    elif entity == "clinics":
        if not CLINIC_KEY_RE.match(bk):
            return False, "REJECTED_INVALID_BUSINESS_KEY", f"Clinic key '{bk}' does not match CLN-###."
        payload_key = payload.get("clinic_id")
        if payload_key is not None and str(payload_key).strip() != bk:
            return False, "REJECTED_INVALID_BUSINESS_KEY", f"Payload clinic_id '{payload_key}' != business_key '{bk}'."

    if op not in {"INSERT", "UPDATE", "DELETE"}:
        return False, "REJECTED_INVALID_OPERATION", f"Unsupported CDC operation: {op!r}"

    if normalize_timestamp(ts_raw) is None:
        return False, "REJECTED_INVALID_TIMESTAMP", f"Missing or invalid event_timestamp: {ts_raw!r}"

    if event.get("source_sequence") is None:
        return False, "REJECTED_MISSING_SEQUENCE", "Missing source_sequence."
    try:
        seq = int(event["source_sequence"])
        if seq <= 0:
            raise ValueError("non-positive")
    except (TypeError, ValueError):
        return False, "REJECTED_INVALID_SEQUENCE", f"Invalid source_sequence: {event.get('source_sequence')!r}"

    return True, "VALID", "Event passed schema & key validation."


def process_cdc_batch(
    *,
    events: list[dict[str, Any]],
    patients_dim: SCDType2Dimension,
    clinics_dim: SCDType2Dimension,
    tracker: ChangeTracker,
    batch_id: str,
    patients_delta: DeltaMergeTable | None = None,
    clinics_delta: DeltaMergeTable | None = None,
) -> dict[str, Any]:
    """Process a CDC batch deterministically with validation, dedup, ordering & soft deletes."""
    valid_patient_events: list[dict[str, Any]] = []
    valid_clinic_events: list[dict[str, Any]] = []
    batch_counts: dict[str, int] = {}

    def _bump(code: str) -> None:
        batch_counts[code] = batch_counts.get(code, 0) + 1

    # Validate before merging so malformed events are always audited & rejected safely
    for ev in events:
        ok, err_code, err_reason = validate_cdc_event(ev)
        if not ok:
            entity = str(ev.get("entity") or "").strip()
            bk = str(ev.get("business_key") or "").strip()
            op = str(ev.get("operation") or "").strip().upper()
            seq = None
            try:
                if ev.get("source_sequence") is not None:
                    seq = int(ev["source_sequence"])
            except (TypeError, ValueError):
                seq = None
            ts_str = str(ev.get("event_timestamp") or "")
            eid = compute_event_id(entity, bk, op, seq, ts_str)
            tracker.record(
                event_id=eid,
                batch_id=batch_id,
                entity=entity,
                business_key=bk,
                operation=op,
                source_sequence=seq,
                event_timestamp=ts_str,
                previous_values=None,
                new_values=ev.get("payload") if isinstance(ev.get("payload"), dict) else {},
                processing_status=err_code,
                reason=err_reason,
            )
            _bump(err_code)
            continue

        if str(ev["entity"]).strip().lower() == "patients":
            valid_patient_events.append(ev)
        else:
            valid_clinic_events.append(ev)

    # Sort deterministically by arrival timestamp, then highest sequence first for identical timestamps
    def _sort_key(e: dict[str, Any]) -> tuple[str, int]:
        return (normalize_timestamp(e["event_timestamp"]) or "", -int(e["source_sequence"]))

    pat_delta_res = None
    cln_delta_res = None

    if patients_delta is not None:
        pat_delta_res = patients_delta.merge_events(
            dim=patients_dim, events=valid_patient_events, tracker=tracker, batch_id=batch_id
        )
        for k, v in pat_delta_res["event_counts"].items():
            batch_counts[k] = batch_counts.get(k, 0) + v
    else:
        for ev in sorted(valid_patient_events, key=_sort_key):
            entity, bk, op = "patients", ev["business_key"].strip(), ev["operation"].strip().upper()
            seq = int(ev["source_sequence"])
            ts_norm = normalize_timestamp(ev["event_timestamp"]) or ""
            eid = compute_event_id(entity, bk, op, seq, ev["event_timestamp"])
            if tracker.is_duplicate_or_replayed(entity, bk, seq, eid):
                status, prev_v, new_v, reason = (
                    "SKIPPED_DUPLICATE_EVENT",
                    None,
                    None,
                    f"Event ({entity}, {bk}, seq={seq}) already recorded in ChangeTracker.",
                )
            else:
                status, prev_v, new_v, reason = patients_dim.apply_event(
                    business_key=bk,
                    operation=op,
                    payload=ev.get("payload") or {},
                    event_timestamp=ts_norm,
                    source_sequence=seq,
                    event_id=eid,
                    change_source=f"CDC_{op}",
                )
            tracker.record(
                event_id=eid,
                batch_id=batch_id,
                entity=entity,
                business_key=bk,
                operation=op,
                source_sequence=seq,
                event_timestamp=ts_norm,
                previous_values=prev_v,
                new_values=new_v,
                processing_status=status,
                reason=reason,
            )
            _bump(status)

    if clinics_delta is not None:
        cln_delta_res = clinics_delta.merge_events(
            dim=clinics_dim, events=valid_clinic_events, tracker=tracker, batch_id=batch_id
        )
        for k, v in cln_delta_res["event_counts"].items():
            batch_counts[k] = batch_counts.get(k, 0) + v
    else:
        for ev in sorted(valid_clinic_events, key=_sort_key):
            entity, bk, op = "clinics", ev["business_key"].strip(), ev["operation"].strip().upper()
            seq = int(ev["source_sequence"])
            ts_norm = normalize_timestamp(ev["event_timestamp"]) or ""
            eid = compute_event_id(entity, bk, op, seq, ev["event_timestamp"])
            if tracker.is_duplicate_or_replayed(entity, bk, seq, eid):
                status, prev_v, new_v, reason = (
                    "SKIPPED_DUPLICATE_EVENT",
                    None,
                    None,
                    f"Event ({entity}, {bk}, seq={seq}) already recorded in ChangeTracker.",
                )
            else:
                status, prev_v, new_v, reason = clinics_dim.apply_event(
                    business_key=bk,
                    operation=op,
                    payload=ev.get("payload") or {},
                    event_timestamp=ts_norm,
                    source_sequence=seq,
                    event_id=eid,
                    change_source=f"CDC_{op}",
                )
            tracker.record(
                event_id=eid,
                batch_id=batch_id,
                entity=entity,
                business_key=bk,
                operation=op,
                source_sequence=seq,
                event_timestamp=ts_norm,
                previous_values=prev_v,
                new_values=new_v,
                processing_status=status,
                reason=reason,
            )
            _bump(status)

    return {
        "batch_id": batch_id,
        "input_events": len(events),
        "status_counts": dict(sorted(batch_counts.items())),
        "watermarks": tracker.get_all_watermarks(),
        "patients_invariants": patients_dim.validate_invariants(),
        "clinics_invariants": clinics_dim.validate_invariants(),
        "patients_delta": pat_delta_res,
        "clinics_delta": cln_delta_res,
    }


def materialize_duckdb(
    *,
    db_path: Path,
    patients_dim: SCDType2Dimension,
    clinics_dim: SCDType2Dimension,
    sec: SecurityManager,
    cdc_report_csv: Path,
    billing_report_csv: Path,
    raw_dir: Path,
) -> Path:
    """Create DuckDB warehouse exposing SCD2 tables, masked views & billing reports."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()

    import pyarrow as pa
    import pyarrow.parquet as pq
    import tempfile

    masked_patients = sec.project_for_role(
        role="analytics_reader",
        zone="curated/gold",
        records=patients_dim.rows,
        exclude_pii=False,
    )

    con = duckdb.connect(str(db_path))
    with tempfile.TemporaryDirectory() as tmp:
        tmp_p = Path(tmp)
        for name, data in (
            ("dim_patients_scd2_unmasked", patients_dim.rows),
            ("dim_patients_scd2", masked_patients),
            ("dim_clinics_scd2", clinics_dim.rows),
        ):
            fp = tmp_p / f"{name}.parquet"
            tbl = pa.Table.from_pylist(data)
            fields = [
                pa.field(f.name, pa.string(), nullable=True) if pa.types.is_null(f.type) else f
                for f in tbl.schema
            ]
            pq.write_table(tbl.cast(pa.schema(fields), safe=False), fp)
            con.execute(f"CREATE TABLE {name} AS SELECT * FROM read_parquet('{fp.as_posix()}')")

    con.execute(f"CREATE TABLE cdc_execution_report AS SELECT * FROM read_csv_auto('{cdc_report_csv.as_posix()}')")
    con.execute(f"CREATE TABLE billing_correction_report AS SELECT * FROM read_csv_auto('{billing_report_csv.as_posix()}')")
    con.execute(f"CREATE TABLE raw_appointments AS SELECT * FROM read_csv_auto('{(raw_dir / 'appointments.csv').as_posix()}')")
    con.execute(f"CREATE TABLE raw_visits AS SELECT * FROM read_csv_auto('{(raw_dir / 'visits.csv').as_posix()}')")
    con.close()
    return db_path


def run_member4_end_to_end(
    raw_dir: str | Path = DEFAULT_RAW_DIR,
    lakehouse_dir: str | Path = DEFAULT_LAKEHOUSE_DIR,
    reports_dir: str | Path = DEFAULT_REPORTS_DIR,
) -> dict[str, Any]:
    """Run complete Member 4 Mission D pipeline end-to-end (including idempotent replay)."""
    raw_path = Path(raw_dir)
    lh_path = Path(lakehouse_dir)
    rep_path = Path(reports_dir)
    rep_path.mkdir(parents=True, exist_ok=True)

    # 1. Reuse Member 1 ADLSGen2Lakehouse Bronze landing read-only
    lh = ADLSGen2Lakehouse(lh_path)
    lh.initialize_zones()
    if not lh.list_manifest():
        bootstrap_raw_lakehouse(raw_dir=raw_path, lakehouse_dir=lh_path)

    # 2. Enforce RBAC via Member 1 SecurityManager
    sec = SecurityManager(audit_log_path=lh_path / "_metadata" / "security_audit.jsonl")
    sec.check_access("transformation_engineer", "landing/raw", "read")
    sec.check_access("transformation_engineer", "curated/gold", "write")

    # 3. Seed baseline SCD Type 2 dimensions (v0 in local Delta-equivalent log)
    patients_dim = load_patient_baseline_from_csv(raw_path / "patients.csv")
    clinics_dim = load_clinic_baseline_from_csv(raw_path / "clinics.csv")

    gold_dir = lh_path / "curated" / "gold"
    patients_delta = DeltaMergeTable(gold_dir / "delta_patients_scd2", partition_col="current_flag")
    clinics_delta = DeltaMergeTable(gold_dir / "delta_clinics_scd2", partition_col=None)

    pat_v0 = patients_delta.commit_snapshot(
        patients_dim.rows, operation="SEED_BASELINE", metrics=patients_dim.validate_invariants(), batch_id="batch_baseline_v0"
    )
    cln_v0 = clinics_delta.commit_snapshot(
        clinics_dim.rows, operation="SEED_BASELINE", metrics=clinics_dim.validate_invariants(), batch_id="batch_baseline_v0"
    )

    # 4. Run Primary CDC Batch (60 events) with fresh ChangeTracker ledger
    ledger_path = lh_path / "_metadata" / "cdc_change_tracker.jsonl"
    if ledger_path.exists():
        ledger_path.unlink()
    tracker = ChangeTracker(ledger_path=ledger_path)
    cdc_events = json.loads((raw_path / "cdc_changes.json").read_text(encoding="utf-8"))

    primary_run = process_cdc_batch(
        events=cdc_events,
        patients_dim=patients_dim,
        clinics_dim=clinics_dim,
        tracker=tracker,
        batch_id="batch_cdc_primary_001",
        patients_delta=patients_delta,
        clinics_delta=clinics_delta,
    )

    # 5. Run Idempotent Replay Batch (exact same 60 events replayed -> 0 new dimension rows!)
    pat_rows_before_replay = len(patients_dim.rows)
    cln_rows_before_replay = len(clinics_dim.rows)
    replay_run = process_cdc_batch(
        events=cdc_events,
        patients_dim=patients_dim,
        clinics_dim=clinics_dim,
        tracker=tracker,
        batch_id="batch_cdc_replay_002",
        patients_delta=patients_delta,
        clinics_delta=clinics_delta,
    )
    replay_new_pat = len(patients_dim.rows) - pat_rows_before_replay
    replay_new_cln = len(clinics_dim.rows) - cln_rows_before_replay

    # 6. Export required CDC & SCD2 CSV reports (PII masked in exported scd_history.csv)
    cdc_csv = tracker.export_csv(rep_path / "cdc_execution_report.csv")
    scd_csv = export_scd_history_csv(
        [patients_dim, clinics_dim],
        rep_path / "scd_history.csv",
        mask_pii_fn=lambda r: sec.mask_patient_record(r, exclude_pii=False),
    )

    # 7. Run Billing Corrections & Revenue Reconciliation (reports/billing_correction_report.csv)
    billing_summary = run_billing_corrections(
        billing_csv=raw_path / "billing.csv",
        payments_csv=raw_path / "payments.csv",
        output_csv=rep_path / "billing_correction_report.csv",
    )

    # 8. Materialize DuckDB database for sql/historical_lookup.sql
    db_path = materialize_duckdb(
        db_path=gold_dir / "carebridge_member4_cdc.duckdb",
        patients_dim=patients_dim,
        clinics_dim=clinics_dim,
        sec=sec,
        cdc_report_csv=cdc_csv,
        billing_report_csv=rep_path / "billing_correction_report.csv",
        raw_dir=raw_path,
    )

    result = {
        "bronze_manifest_entries": len(lh.list_manifest()),
        "delta_baseline_versions": {"patients": pat_v0, "clinics": cln_v0},
        "primary_cdc_batch": primary_run,
        "replay_cdc_batch": {
            "batch_id": replay_run["batch_id"],
            "status_counts": replay_run["status_counts"],
            "new_patient_versions": replay_new_pat,
            "new_clinic_versions": replay_new_cln,
            "idempotent": replay_new_pat == 0 and replay_new_cln == 0,
        },
        "billing_corrections": billing_summary,
        "point_in_time_demo": {
            "PAT-00012 @ 2023-02-14": (patients_dim.lookup_as_of("PAT-00012", "2023-02-14 00:00:00") or {}).get("city"),
            "PAT-00012 @ 2023-03-01": (patients_dim.lookup_as_of("PAT-00012", "2023-03-01 00:00:00") or {}).get("city"),
            "PAT-00012 @ 2026-06-16": (patients_dim.lookup_as_of("PAT-00012", "2026-06-16 00:00:00") or {}).get("city"),
            "PAT-00007 @ 2026-06-16": (patients_dim.lookup_as_of("PAT-00007", "2026-06-16 00:00:00") or {}).get("city"),
            "PAT-00031 @ 2026-06-01": (patients_dim.lookup_as_of("PAT-00031", "2026-06-01 00:00:00") or {}).get("is_deleted"),
            "PAT-00031 @ 2026-06-16": (patients_dim.lookup_as_of("PAT-00031", "2026-06-16 00:00:00") or {}).get("is_deleted"),
        },
        "artifacts": {
            "cdc_execution_report": cdc_csv.as_posix(),
            "scd_history": scd_csv.as_posix(),
            "billing_correction_report": (rep_path / "billing_correction_report.csv").as_posix(),
            "duckdb_path": db_path.as_posix(),
            "change_tracker_ledger": ledger_path.as_posix(),
        },
    }
    (lh_path / "_metadata" / "member4_cdc_summary.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8"
    )
    return result


if __name__ == "__main__":
    print(json.dumps(run_member4_end_to_end(), indent=2))
