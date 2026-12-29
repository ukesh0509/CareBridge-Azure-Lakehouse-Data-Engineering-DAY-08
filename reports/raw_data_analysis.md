# CareBridge Raw Data Analysis Report — Member 4 (CDC & Historical Data Engineer)

> **Official `main` Branch Analyzed:** `origin/main` at commit `c45991b` (PR #1 `day08/charan` merged)  
> **Assigned Member 4 Branch:** `day08/siddiq` (synced locally to `c45991b`; `main` & `data/raw/` untouched)  
> **Assigned Mission:** **Mission D — CDC, Slowly Changing Dimensions (SCD Type 2), Upserts, Historical Queries & Billing Corrections**  
> **Source Files Inspected:** Read-only analysis of all 7 datasets in `data/raw/`  

---

## 1. Existing Team Implementations & Architecture Baseline

| Member | Branch | Role | Status on `main` | Existing Artifacts |
| :--- | :--- | :--- | :--- | :--- |
| Member 1 | `day08/charan` | Storage, Data & Security (Missions A & G) | **Merged** (`c45991b`) | `data/raw/*` (7 files), `scripts/generate_data.py`, `src/storage.py`, `src/security.py`, `config/access_policies.json`, `docs/storage_architecture.md`, `docs/security_governance.md`, `tests/test_member1.py` |
| Member 3 | `day08/ukesh` | Databricks / PySpark & Delta Quality (Missions C & E) | **Merged on `origin/main`** (`e05d064`, PR #3) | `run_member3.py`, `src/member3_contract.py`, `tests/test_member3_contract.py`, `docs/member3_handoff.md` (explicitly hands off CDC, event ordering & SCD2 to Member 4!) |
| Member 2 | `day08/premchand` / `channabasava` | ADF Ingestion (Mission B) | Remote branch `8b3c1a9` (not merged to `main`) | Pending merge to `main`; Member 4 consumes read-only `data/raw/` directly |
| **Member 4** | **`day08/siddiq`** | **CDC & Historical Data Engineer (Mission D)** | **In Progress** | Implementing `src/cdc_processor.py`, `src/scd_type2.py`, `src/delta_merge.py`, `src/billing_corrections.py`, `src/change_tracker.py`, `sql/historical_lookup.sql`, `tests/test_cdc.py`, `tests/test_scd_type2.py` |
| Member 5 | Unmerged | Analytics & Integration (Mission F) | Pending | None on `main` |

**Existing Bronze / Silver / Gold Design (from `docs/storage_architecture.md` & `src/storage.py`):**
- `data/lakehouse/landing/raw/` (Bronze): immutable copies partitioned by `source`, `ingest_date`, `batch_id` + SHA-256 manifest.
- `data/lakehouse/validated/silver/` (Silver): cleaned tables (`patients` by `source_system`, `clinics` unpartitioned, `billing`/`payments`/`visits`/`appointments` by month).
- `data/lakehouse/curated/gold/` (Gold): `dim_patients_scd2` (partitioned by `current_flag`), `dim_clinics_scd2` (unpartitioned), plus facts & masked views via `src/security.py`.
- `data/lakehouse/quarantine/`: invalid records with error metadata.
- **Confirmed:** Zero prior CDC, SCD Type 2, Delta Merge, or billing correction code exists on `main`.

---

## 2. Raw Dataset Inventory (Verified on `main`)

| File | Format | Raw Rows | Distinct Key | Size (Bytes) | Role in Member 4 (Mission D) | SHA-256 (first 16 hex) |
| :--- | :---: | ---: | ---: | ---: | :--- | :--- |
| `data/raw/cdc_changes.json` | JSON | 60 events | 59 `source_sequence` | 24,100 | **Primary CDC stream** (`INSERT`, `UPDATE`, `DELETE`) | `40afdf411313168d` |
| `data/raw/patients.csv` | CSV | 5,100 | 5,000 `patient_id` | 429,217 | **Primary SCD2 dimension seed** (+100 duplicate updates) | `9b5ba8b3d232ab36` |
| `data/raw/clinics.csv` | CSV | 12 | 12 `clinic_id` | 603 | **Secondary SCD2 dimension seed** (`CLN-012` inactive) | `e35335bf53dfd68b` |
| `data/raw/billing.csv` | CSV | 6,150 | 6,000 `bill_id` | 518,049 | **Primary billing correction source** (+150 late adjustments, 5 invalid neg-net) | `650e541c07f55afc` |
| `data/raw/payments.csv` | CSV | 6,000 | 6,000 `payment_id` | 435,918 | **Cross-check** for adjustment-driven overpayment shift | `8fd24aa235a16609` |
| `data/raw/appointments.csv` | CSV | 16,300 | 16,000 `appointment_id` | 1,460,026 | Lineage check (soft-deleted patients own 21 appointments) | `f7e656e7ec1d5d10` |
| `data/raw/visits.csv` | CSV | 11,000 | 11,000 `visit_id` | 901,016 | Lineage check (soft-deleted patients own 14 visits; 1:1 to bills) | `be3d8ae7927c5589` |

---

## 3. Deep Analysis of `cdc_changes.json`

- **Total Events:** `60` (`2026-06-15T10:01:00Z` to `2026-06-15T14:03:00Z`; all ISO-8601 UTC `YYYY-MM-DDTHH:MM:SSZ`).
- **Entities & Operations:**
  - `patients | INSERT`: **20 events** (`PAT-05001`..`PAT-05020`, `source_sequence` `1001`..`1020`, `10:01Z`..`10:20Z`). None exist in raw `patients.csv`.
  - `patients | UPDATE`: **32 events** targeting `PAT-00001`..`PAT-00030` (`source_sequence` `1021`..`1050` + duplicate `1026` + stale `977`):
    - **1 exact duplicate delivery:** `PAT-00006`, `source_sequence=1026`, `2026-06-15T11:06:00Z`, `city='Kolkata'` appears **twice identically** (indices 25 and 50).
    - **1 out-of-order stale UPDATE:** `PAT-00007`, `source_sequence=977`, `event_timestamp='2026-06-15T13:00:00Z'`, `city='LegacyCity'` arrives **after** valid `source_sequence=1027` (`11:07:00Z`, `city='Ahmedabad'`). Must reject!
    - **3 no-op UPDATEs (city unchanged vs raw latest):** `PAT-00021` (`seq=1041`, `Chennai`), `PAT-00022` (`seq=1042`, `Chennai`), `PAT-00029` (`seq=1049`, `Mumbai`).
    - **27 effective city-change UPDATEs**, including **`PAT-00012`** and **`PAT-00019`** which ALSO had raw `PARTNER_API` updates — producing **3-version SCD Type 2 timelines**!
      - `PAT-00012`: `Mumbai` (`2023-01-01`) → `Kolkata` (`2023-02-17 01:00:00`) → `Bhubaneswar` (`2026-06-15 11:12:00`, `seq=1032`).
      - `PAT-00019`: `Hyderabad` (`2023-01-04`) → `Pune` (`2023-05-03 17:00:00`) → `Chennai` (`2026-06-15 11:19:00`, `seq=1039`).
  - `patients | DELETE`: **5 events** (`PAT-00031`..`PAT-00035`, `source_sequence` `1051`..`1055`, `12:01Z`..`12:05Z`, `delete_reason='synthetic_erasure_request'`). All 5 exist in raw `patients.csv` and own **21 appointments, 14 visits, and 8 bills** → must use **soft-delete tombstones** (`is_deleted=1`, never hard-delete!).
  - `clinics | UPDATE`: **3 events** (`CLN-001` `seq=1056`, `CLN-002` `seq=1057`, `CLN-003` `seq=1058`, `14:01Z`..`14:03Z`) appending `" Hub"` to `clinic_name`.
- **Sequence Range & Gaps:** `977`–`1058`; gap `(977, 1001)` is purely caused by the injected stale `seq=977` record.
- **High Watermarks (post-apply):** `patients = 1055`, `clinics = 1058`.

---

## 4. Deep Analysis of `patients.csv`, `clinics.csv`, `billing.csv` & `payments.csv`

### 4.1 `patients.csv` (5,100 rows, 5,000 unique `patient_id`)
- **PII Fields (per `config/access_policies.json`):** `full_name`, `date_of_birth` (`PII_RESTRICTED` — masked via Member 1's `SecurityManager` in analytics-facing exports).
- **Duplicate / Historical Updates:** `100` business keys appear twice (`+5 days` `updated_at`, `source_system='PARTNER_API'`, `0` exact full-row duplicates):
  - **`87`** change `city` → SCD Type 2 `v1 → v2`!
  - **`13`** keep the exact same `city` → skipped as no-ops on tracked business attributes (`full_name`, `date_of_birth`, `city`).
- **Date Ranges:** `date_of_birth` `1955-01-02`..`2005-08-24`; `registration_date` `2022-04-07`..`2024-12-02`; `updated_at` `2022-04-15 05:00:00`..`2025-03-23 12:00:00`. `0` nulls, `0` temporal inversions.

### 4.2 `clinics.csv` (12 rows, 12 unique `clinic_id`)
- `CLN-001`..`CLN-011` active (`Y`); `CLN-012` (`CareBridge Legacy Annex`, Delhi, North) inactive (`N`).
- `0` nulls, `0` duplicates, `0` references to `CLN-012` in appointments/visits.

### 4.3 `billing.csv` (6,150 rows, 6,000 unique `bill_id`, 6,000 unique `visit_id`)
- **Raw Totals (INFLATED — DO NOT USE DIRECTLY):** `SUM(gross_amount) = 27,406,116.57`, `SUM(net_amount) = 24,551,508.67`.
- **150 Late-Arriving Billing Corrections:**
  - `150` unique `bill_id`s appear twice: original row + adjustment row **`+3 days`** `updated_at`, **`discount_amount` raised to 25% of gross**, `bill_status = 'Adjusted'`.
  - **150/150 decrease `net_amount`** (original sum `656,507.74` → corrected sum `552,070.05`; **net delta = `-104,437.69`**!).
  - **Double-count trap:** Naively summing raw `billing.csv` adds both versions (`+656,507.74` net error)!
- **5 Invalid Negative-Net Rows (Quarantine):** `BILL-000001`, `BILL-000251`, `BILL-000501`, `BILL-000751`, `BILL-001001` all have `net_amount = -100.00` (`gross - discount != net`, `26,108.23` gross total, `0` overlap with the 150 late adjustments).
- **Clean Valid Totals (5,995 valid unique bills):**
  - Gross: `26,643,914.99`
  - Earliest Discount / Net: `2,643,976.37` / `23,999,938.62`
  - Latest (Corrected) Discount / Net: `2,748,414.06` / **`23,895,500.93`**
  - Net Delta from Corrections: **`-104,437.69`**

### 4.4 `payments.csv` Cross-Check (6,000 rows, 1:1 with unique `bill_id`)
- `Success`: `5,300` rows, **`19,747,987.12`** (note: 4 rows on quarantined neg-net bills have `payment_amount = 0.00` due to `max(0.0, net)` in generator).
- `Failed`: `279` rows, `1,122,725.60`. `Pending`: `421` rows, `0.00`.
- **Late-Correction Impact on Payments:** **103** of the 150 corrected bills had already been paid in full at the original `net_amount` — after the 25% discount correction, `MATCHED_FULL` shifts **`4,328 → 4,225` (`-103`)** and `OVERPAID` shifts **`193 → 296` (`+103`)**!

---

## 5. Key Design Rules Derived from Main Data

1. **Change Tracking & Replay Idempotency (`src/change_tracker.py`):** Deterministic `event_id` + `(entity, business_key, source_sequence)` deduplication persisted in JSONL ledger.
2. **Event Validation (`src/cdc_processor.py`):** Reject missing/malformed `business_key`, payload key mismatches, and missing/invalid `event_timestamp` before touching dimension state.
3. **Sequence Ordering Guard (`src/cdc_processor.py` + `src/delta_merge.py`):** Process events in arrival order (`event_timestamp`) and reject any event with `source_sequence <= current.last_source_sequence` — catches `PAT-00007 seq=977 LegacyCity` definitively.
4. **SCD Type 2 Contract (`src/scd_type2.py`):** Maintain `effective_from`, `effective_to` (open = `9999-12-31 23:59:59`), `current_flag` (`Y`/`N`), `version_num`, `is_deleted`, `delete_reason`, `attr_hash`, `last_source_sequence`, `last_event_id`. Soft-delete tombstones preserve historical joins to appointments, visits, and bills.
5. **Local Delta Merge Equivalent (`src/delta_merge.py`):** Transactional Parquet snapshots + `_delta_log/NNNNNN.json` commit journal supporting `INSERT`, `UPDATE`, soft-delete `DELETE`, idempotency, sequence guards, and version time travel (documented replacement for live Databricks `delta-spark` cluster).
6. **Billing Correction Replacement (`src/billing_corrections.py`):** Match by `bill_id`, quarantine 5 negative-net rows, replace (never sum) corrected versions, preserve full history in `reports/billing_correction_report.csv`, and reconcile against `payments.csv`.
