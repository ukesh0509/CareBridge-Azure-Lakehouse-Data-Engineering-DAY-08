# CareBridge Member 4 — Architecture Documentation (Mission D)

**Role:** Member 4 — CDC & Historical Data Engineer  
**Branch:** `day08/siddiq` (based on `main c45991b`; Member 3 merged on `origin/main e05d064`)  

---

## 1. Deployed vs. Simulated vs. Target Azure Boundary

| Component | Local Hackathon Execution (Implemented & Verified) | Target Azure Cloud Design (Blueprint Only — Not Deployed) |
| :--- | :--- | :--- |
| Bronze Raw Landing | Member 1 `src/storage.py` (`data/lakehouse/landing/raw`, SHA-256 manifest) | ADLS Gen2 (`abfss://lakehouse@stcarebridgelakehouse.dfs.core.windows.net/`) |
| CDC Change Feed | `data/raw/cdc_changes.json` (60 events) via `src/cdc_processor.py` | Azure Event Hubs / SQL Server CDC → ADF / Databricks Auto Loader |
| Event Ledger & Dedup | `src/change_tracker.py` (`_metadata/cdc_change_tracker.jsonl` + CSV export) | Delta Lake control table / checkpoint store |
| SCD Type 2 Engine | `src/scd_type2.py` (`effective_from`, `effective_to`, `current_flag`, soft-delete) | Databricks Delta Lake SCD2 table (`sql/delta_merge_reference.sql`) |
| Delta MERGE & Time Travel | `src/delta_merge.py` (`_delta_log/NNNNNN.json` + immutable Parquet `v000000+`) | Native `delta-spark` / Databricks Delta Lake `MERGE INTO` + `VERSION AS OF` |
| Billing Corrections | `src/billing_corrections.py` (exact `Decimal` replacement + reconciliation) | Databricks Gold financial close pipeline |
| Historical SQL Engine | DuckDB 2.0.1 running `sql/historical_lookup.sql` | Databricks SQL / Unity Catalog |
| Security & PII Masking | Member 1 `src/security.py` (`REDACTED_<sha256[:8]>`, `YYYY-**-**`) | Entra ID RBAC + Unity Catalog column masking + Azure Key Vault |

> **Why local Delta simulation?** `delta-spark` is not installed in this Python 3.12 Windows environment (`pyspark` is installed without `delta-spark`). `src/delta_merge.py` provides a transparent, reproducible, transactional equivalent (`_delta_log` JSON commits + immutable Parquet version snapshots).

---

## 2. Architecture Diagrams (Editable Mermaid Sources + Exported PNGs)

1. **CDC Processing Architecture:** [`diagrams/01_cdc_processing_architecture.mmd`](../diagrams/01_cdc_processing_architecture.mmd) | [`01_cdc_processing_architecture.png`](../diagrams/01_cdc_processing_architecture.png)
2. **SCD Type 2 Historical Data Workflow:** [`diagrams/02_scd_type2_workflow.mmd`](../diagrams/02_scd_type2_workflow.mmd) | [`02_scd_type2_workflow.png`](../diagrams/02_scd_type2_workflow.png)
3. **Billing Correction & Revenue Reconciliation:** [`diagrams/03_billing_correction_reconciliation_workflow.mmd`](../diagrams/03_billing_correction_reconciliation_workflow.mmd) | [`03_billing_correction_reconciliation_workflow.png`](../diagrams/03_billing_correction_reconciliation_workflow.png)
4. **End-to-End Technical Architecture:** [`diagrams/04_member4_end_to_end_architecture.mmd`](../diagrams/04_member4_end_to_end_architecture.mmd) | [`04_member4_end_to_end_architecture.png`](../diagrams/04_member4_end_to_end_architecture.png)

---

## 3. Core Design Guarantees

- **Validation Before Mutation:** Every CDC event passes `validate_cdc_event()` (entity allowlist, `PAT-#####`/`CLN-###` regex, payload key match, parseable ISO timestamp, positive integer `source_sequence`) before touching any dimension state.
- **Idempotency & Replay Safety:** `ChangeTracker` records deterministic `event_id` and `(entity, business_key, source_sequence)` in a durable JSONL ledger. Replaying an identical batch (even after reloading the tracker from disk) yields `0` new versions.
- **Out-of-Order / Stale Protection:** Processing events in arrival order (`event_timestamp`, tie-broken by `-source_sequence`) lets us catch and reject stale `PAT-00007 seq=977 LegacyCity` against committed `seq=1027 Ahmedabad`.
- **Attribute-Hash No-Op Guard:** Unchanged attributes (`PAT-00021`, `PAT-00022`, `PAT-00029`) skip version creation cleanly.
- **Soft-Delete Tombstones:** `DELETE` closes the previous version (`current_flag='N'`, `effective_to=event_timestamp`) and inserts a tombstone (`is_deleted=1`, `current_flag='Y'`, `delete_reason='synthetic_erasure_request'`), retaining all 21 historical appointments and 14 visits.
- **Billing Replacement Rule:** Late adjustments overwrite prior amounts (never added!). Invalid negative-net rows (`-100.00`) are quarantined prior to aggregation.
- **PII Protection:** Exported `reports/scd_history.csv` and DuckDB `dim_patients_scd2` mask `full_name` and `date_of_birth` through Member 1's `SecurityManager`.

---

## 4. Team Integration & Non-Overlap

- **Member 1 (`day08/charan`, `c45991b`):** Reuses `data/raw/*`, `src/storage.py`, `src/security.py`, `config/access_policies.json` read-only with zero modifications.
- **Member 3 (`day08/ukesh`, `origin/main e05d064`):** Member 3's `docs/member3_handoff.md` explicitly delegates CDC, event ordering, and SCD Type 2 to Member 4. Zero overlapping filenames or paths.
- **Member 5 (Analytics & BI):** Can consume DuckDB `carebridge_member4_cdc.duckdb`, `delta_patients_scd2/current/`, `delta_clinics_scd2/current/`, and `reports/billing_correction_report.csv` directly.
