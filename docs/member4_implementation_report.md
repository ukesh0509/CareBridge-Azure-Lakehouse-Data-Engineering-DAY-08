# CareBridge Member 4 — Implementation Report (Mission D)

**Role:** Member 4 — CDC & Historical Data Engineer  
**Branch:** `day08/siddiq` (based on `main c45991b`; `main` & `data/raw/` untouched)  
**Primary Mission:** **Mission D — CDC, Slowly Changing Dimensions (SCD Type 2), Delta Merge, Historical Queries & Billing Corrections**

---

## 1. Modules Implemented

| File | Responsibility | Key Execution Result |
| :--- | :--- | :--- |
| [`src/change_tracker.py`](../src/change_tracker.py) | Deterministic `event_id`, JSONL audit ledger, duplicate/replay detection, high watermarks, previous/new JSON diffs | Tracks 120 events (60 primary + 60 replay); watermarks `patients=1055`, `clinics=1058` |
| [`src/scd_type2.py`](../src/scd_type2.py) | `effective_from`, `effective_to`, `current_flag`, `version_num`, `is_deleted`, `attr_hash`, `lookup_as_of()`, `validate_invariants()` | `dim_patients_scd2`: `5,139` rows (`5,015` active, `5` tombstones, `119` closed); `dim_clinics_scd2`: `15` rows (`12` current, `11` `active_flag='Y'`) |
| [`src/delta_merge.py`](../src/delta_merge.py) | Local Delta-equivalent atomic Parquet snapshots + `_delta_log/NNNNNN.json` commit journal + time travel + Hive partitioning | 3 versions committed (`v0` baseline, `v1` primary CDC, `v2` replay with 0 new rows) |
| [`src/cdc_processor.py`](../src/cdc_processor.py) | Validates business keys/timestamps, deterministic arrival ordering, orchestrates CDC + replay + DuckDB + CSV exports + Member 1 PII masking | Primary: `20 INS`, `30 UPD`, `5 DEL`, `1 DUP`, `1 OOO`, `3 NOOP`; Replay: `60/60 SKIPPED_DUPLICATE_EVENT` |
| [`src/billing_corrections.py`](../src/billing_corrections.py) | Quarantines 5 negative-net rows, replaces 150 late 25% discount corrections (NO addition!), reconciles vs `payments.csv` | Net: `23,999,938.62 → 23,895,500.93` (delta `-104,437.69`); double-counting prevented: `656,507.74`; `103` flipped to `OVERPAID` |
| [`sql/historical_lookup.sql`](../sql/historical_lookup.sql) | Executable DuckDB SQL for current rows, `AS OF` past-date lookups, full key history, duplicate/range/1-current validation, lineage, audit & billing | 10/10 queries execute cleanly; **0** duplicate current, **0** invalid ranges, **0** overlaps, **0** gaps |
| [`sql/delta_merge_reference.sql`](../sql/delta_merge_reference.sql) | Azure Databricks Delta Lake `MERGE INTO` production blueprint | Reference only (not executed on live Azure) |

---

## 2. Exact Required CSV Deliverables

- [`reports/cdc_execution_report.csv`](../reports/cdc_execution_report.csv) — **120 data rows** (60 primary batch + 60 replay batch) with `event_id`, `batch_id`, `entity`, `business_key`, `operation`, `source_sequence`, `event_timestamp`, `previous_values`, `new_values`, `processing_status`, `reason`, `processed_at`.
- [`reports/scd_history.csv`](../reports/scd_history.csv) — **5,154 data rows** (`5,139` PII-masked patient versions + `15` clinic versions) with `effective_from`, `effective_to`, `current_flag`, `is_deleted`, `delete_reason`, `last_source_sequence`, `last_event_id`, `last_change_event`.
- [`reports/billing_correction_report.csv`](../reports/billing_correction_report.csv) — **155 data rows** (`150` `CORRECTED_REPLACED` + `5` `QUARANTINED`) showing original vs corrected amounts, `adjustment_delta`, `paid_success_amount`, and before/after reconciliation status.

---

## 3. Issues Discovered & Resolved During Execution

1. **DuckDB Reserved Keyword `overlaps`:** Renamed CTE `overlaps` → `overlap_issues` and `gaps` → `gap_issues` in `sql/historical_lookup.sql` (`Q5`).
2. **DuckDB `read_csv_auto` Empty String Type Inference:** In `Q9`, empty `corrected_net_amount` cells on quarantined rows became SQL `NULL` in a `DOUBLE` column; switched to `COALESCE(CAST(... AS DOUBLE), 0)`.
3. **Windows `pytest` Import Path:** Bare `pytest` omits CWD from `sys.path` on Windows; updated runners and docs to `python -m pytest`.
4. **Clinic `current_active` Semantics in Test:** Distinguished `is_deleted == 0` (`12` non-deleted clinics) from `active_flag == 'Y'` (`11` operationally active clinics, excluding `CLN-012`) in `tests/test_scd_type2.py`.
5. **Matplotlib `_arrow` Label Argument:** Passed `label=` explicitly instead of positional string colliding with `ls` in `scripts/generate_member4_diagrams.py`.
6. **Remote Discovery:** Re-fetching caught Member 3's PR #3 newly merged on `origin/main` (`e05d064`) and Member 2's branch update (`8b3c1a9`). Confirmed zero file collisions and respected Member 3's explicit handoff of CDC/SCD2 to Member 4 without touching `main` or merging without approval.

---

## 4. Known Limitations

- **Delta Lake Runtime:** `delta-spark` is not installed locally (`pyspark` is installed without `delta-spark`). `src/delta_merge.py` delivers a reproducible `_delta_log` + immutable Parquet snapshot equivalent; production Databricks SQL is in `sql/delta_merge_reference.sql`.
- **OS Terminal Screenshots:** Headless Windows PowerShell has no interactive desktop console to photograph. Exact verbatim UTF-8 subprocess logs are archived in `evidence/*.log` (no synthetic/AI terminal screenshots created).
- **Live Azure Services:** All execution is local simulation using 100% synthetic data; no live Azure resources, credentials, or tokens are used.
