# CareBridge ADLS Gen2 Storage Architecture

## 1. Overview & Deployed vs. Simulated Components

This document defines the **ADLS Gen2 Lakehouse Foundation (Mission A)** for the CareBridge Healthcare Analytics platform.

| Component | Azure Target Service | Current Implementation |
| :--- | :--- | :--- |
| Hierarchical Storage | Azure Data Lake Storage Gen2 (`abfss://lakehouse@stcarebridgelakehouse.dfs.core.windows.net/`) | **Simulated locally** in `data/lakehouse/` via `src/storage.py` |
| Raw Source Datasets | Operational SQL, CSV drops, Partner APIs | **Generated locally** (synthetic only) in `data/raw/` via `scripts/generate_data.py` |
| Ingestion Manifest | Delta / Azure Table metadata store | **Simulated locally** in `data/lakehouse/_metadata/ingestion_manifest.json` |

---

## 2. Lakehouse Zone Layout

```text
data/lakehouse/
├── landing/raw/                         # Bronze: immutable original source files
│   └── source=<dataset>/
│       └── ingest_date=YYYY-MM-DD/
│           └── batch_id=<batch_id>/
│               └── <original_filename>
├── validated/silver/                    # Silver: standardized, deduplicated tables
│   └── <dataset>/<partition_key>=<val>/
├── curated/gold/                        # Gold: reconciled analytics facts & SCD2 dims
│   └── <table_name>/<partition_key>=<val>/
├── quarantine/                          # Rejected/malformed records with error metadata
│   └── <dataset>/ingest_date=YYYY-MM-DD/
└── _metadata/                           # Ingestion manifests, checksums, audit logs
    ├── ingestion_manifest.json
    └── security_audit.jsonl
```

---

## 3. Raw File Preservation & Checksum Tracking

Every file landed into `landing/raw` via `ADLSGen2Lakehouse.land_raw_file()`:
1. Preserves the exact original bytes (`shutil.copy2`) without in-place mutation.
2. Computes a **SHA-256 checksum** (`compute_sha256`).
3. Appends an `IngestionRecord` to `_metadata/ingestion_manifest.json` containing:
   - `batch_id`
   - `source_name`
   - `source_identity` (e.g., `EHR_SQL_EXPORT`, `CLINIC_SCHEDULER`, `REVENUE_CYCLE_SQL`)
   - `ingest_date` (`YYYY-MM-DD`)
   - `ingestion_timestamp` (UTC ISO-8601)
   - `checksum_sha256`
   - `file_size_bytes`
   - `landing_path`
   - `processing_status` (`LANDED`)
4. Supports integrity verification via `verify_checksum(batch_id)`.

---

## 4. Partitioning Strategy & Justification

To avoid excessive small files (the "small-file problem") while preserving partition pruning efficiency:

| Zone | Dataset / Table | Partition Column(s) | Justification |
| :--- | :--- | :--- | :--- |
| `landing/raw` | All 7 sources | `source`, `ingest_date`, `batch_id` | Isolates daily drops and supports idempotent batch replay without overwriting prior runs. |
| `validated/silver` | `appointments` | `appointment_month` (`YYYY-MM`) | ~16,000+ rows across 12 months yields ~1,300+ rows/partition; daily or clinic-level partitioning would create tiny files. |
| `validated/silver` | `visits` | `visit_month` (`YYYY-MM`) | Matches clinical reporting time windows with balanced file sizes. |
| `validated/silver` | `billing`, `payments` | `bill_month`, `payment_month` | Aligns with monthly financial reconciliation and late billing adjustment windows. |
| `validated/silver` | `patients` | `source_system` | Low-cardinality (3 values: `EHR_SQL`, `CLINIC_CSV`, `PARTNER_API`), avoids fragmenting 5,000 rows. |
| `validated/silver` | `clinics` | *Unpartitioned* | Reference table (12 rows); partitioning adds metadata overhead with zero pruning benefit. |
| `curated/gold` | `dim_patients_scd2` | `current_flag` | Separates active current-state lookups (`Y`) from historical versions (`N`). |

---

## 5. Synthetic Source Datasets & Scale Plan

Generated deterministically (`SEED = 42`) in `data/raw/`:

| Dataset | File | Base Rows | Injected Edge Cases |
| :--- | :--- | :--- | :--- |
| Clinics | `clinics.csv` | 12 | 1 inactive clinic (`CLN-012`) |
| Patients | `patients.csv` | 5,000 (+100 dups) | Duplicate updates across `PARTNER_API` |
| Appointments | `appointments.csv` | 16,000 (+300 dups) | Mixed status casing, 5% variant timestamps, 10 unknown clinics, 5 null patient IDs |
| Visits | `visits.csv` | 11,000 | Linked to valid non-cancelled appointments |
| Billing | `billing.csv` | 6,000 (+150 adj) | 150 late billing corrections, 5 negative `net_amount` test rows |
| Payments | `payments.csv` | 6,000 | Full, partial, pending, failed, and overpaid scenarios |
| CDC Stream | `cdc_changes.json` | 60 events | `INSERT`, `UPDATE`, `DELETE`, 1 duplicate event, 1 out-of-order `source_sequence` |

### Scale-Test Plan
If scaling to 1M+ appointments in Azure Databricks:
- Increase `scripts/generate_data.py --appointments 1000000` (or generate partitioned Parquet directly in Spark).
- Enable Delta Lake `OPTIMIZE ... ZORDER BY (clinic_id, patient_id)` on Silver/Gold tables.
- Use Auto Loader (`cloudFiles`) in Databricks to stream new `landing/raw` batches incrementally.
