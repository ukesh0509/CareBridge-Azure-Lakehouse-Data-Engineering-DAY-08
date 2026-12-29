# CareBridge Member 4 — 2–3 Minute Live Demo Script (Mission D)

**Presenter:** Siddiq (Member 4 — CDC & Historical Data Engineer)  
**Branch:** `day08/siddiq`  
**Total Runtime:** ~2 minutes 45 seconds  

---

## [0:00 – 0:25] 1. Role & Problem Statement
> "Hi everyone, I'm Siddiq, Member 4 — CDC & Historical Data Engineer for CareBridge Mission D. Starting strictly from the original `main` datasets (`c45991b`), I analyzed `cdc_changes.json` (60 events), `patients.csv` (5,100 rows with 100 duplicate updates), `clinics.csv`, `billing.csv` (6,150 rows with 150 late adjustments and 5 negative-net errors), and `payments.csv`. Notice Member 1's raw files and security modules stay completely untouched."

Show:
```powershell
git branch --show-current
git status --short
```

## [0:25 – 1:10] 2. Run CDC + SCD Type 2 + Local Delta Merge + Idempotent Replay
> "Now I'll run `src.cdc_processor`, which validates business keys and timestamps, seeds SCD Type 2 baseline dimensions from raw CSVs as Delta version 0, applies the 60 CDC events with `ChangeTracker`, and immediately replays the exact same 60 events again."

```powershell
python -m src.cdc_processor
```

Call out on screen:
- **Primary batch (60 events):** `20 INSERT`, `30 UPDATE` (27 patient city moves + 3 clinic Hub renames), `5 DELETE` soft-deletes, `1` duplicate skipped (`PAT-00006 seq=1026`), `1` stale out-of-order rejected (`PAT-00007 seq=977 LegacyCity`), `3` no-ops skipped (`PAT-00021/22/29`).
- **High watermarks:** `patients=1055`, `clinics=1058`.
- **Replay batch (same 60 events):** **`60/60 SKIPPED_DUPLICATE_EVENT`, `0` new patient or clinic versions** — proving durable idempotency!
- **Note transparently:** Because `delta-spark` isn't installed locally, `src/delta_merge.py` writes an atomic local equivalent (`_delta_log/000000..000002.json` + immutable Parquet snapshots), and `sql/delta_merge_reference.sql` provides the Azure Databricks Delta Lake `MERGE INTO` blueprint.

## [1:10 – 1:50] 3. Historical Lookups & SCD Type 2 Validation SQL
> "Next, let's prove our SCD Type 2 invariants and point-in-time `AS OF` queries in DuckDB using `sql/historical_lookup.sql`."

Open `evidence/03_scd_history_and_sql.log` (or run DuckDB) and highlight:
- **`Q1`:** `dim_patients_scd2` has `5,139` versions, `5,020` distinct keys (`5,015` active + `5` soft-deleted tombstones); `dim_clinics_scd2` has `15` versions (`12` current, `11` active, `CLN-012` retained inactive).
- **`Q2` (`AS OF`):** `PAT-00012` returns **`Mumbai` (`2023-02-14`) → `Kolkata` (`2023-03-01`) → `Bhubaneswar` (`2026-06-16`)**.
- **`Q3`:** `PAT-00007` stays **`Ahmedabad`** — `LegacyCity` never overwrote it!
- **`Q4/Q5/Q6`:** **`0`** duplicate current records, **`0`** invalid ranges, **`0`** overlaps, **`0`** gaps, **`0`** violations!
- **`Q7`:** Soft-deleted patients (`PAT-00031..35`) retain all **21 appointments and 14 visits**.

## [1:50 – 2:25] 4. Billing Corrections (No Double-Counting!)
> "Finally, let's verify late-arriving billing corrections. Naive summation of raw `billing.csv` inflates net revenue by over 656k. Our replacement engine quarantines the 5 negative-net rows (`-100.00`), applies all 150 late 25% discount corrections by replacing prior versions, and reconciles against `payments.csv`."

```powershell
python -m src.billing_corrections
```

Call out:
- Original valid net: `23,999,938.62` → Corrected valid net: **`23,895,500.93`** (delta **`-104,437.69`**).
- Double-counting prevented: **`656,507.74`**.
- **103** bills shifted from `MATCHED_FULL` (`4,328→4,225`) to `OVERPAID` (`193→296`).

## [2:25 – 2:45] 5. Real Automated Testing & Handover
> "Every single scenario — INSERT, UPDATE, soft DELETE, duplicate delivery, replay, out-of-order rejection, multi-version history, no-op skip, late billing correction, no double-count, invalid key, invalid timestamp, plus Member 1's regression suite — is verified via `pytest`."

```powershell
python -m pytest tests/test_cdc.py tests/test_scd_type2.py tests/test_member1.py -v
```
> "All CSV reports are exported under `reports/`, verbatim execution logs under `evidence/`, editable Mermaid + PNG diagrams under `diagrams/`, and Member 1's raw datasets remain SHA-256 identical. Thank you!"
