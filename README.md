# CareBridge – Metadata-Driven Data Ingestion Pipeline

## Individual Contribution

**Module:** Data Ingestion, Validation & Reliability  
**Project:** CareBridge – AI-Powered Autonomous Data Pipeline Recovery & Reliability Platform  
**Role:** Data Ingestion & Validation Engineer

---

## 1. Overview

Developed a metadata-driven data ingestion pipeline for the CareBridge healthcare data platform.

The module simulates an Azure Data Factory-style ingestion workflow using Python. It supports multiple healthcare data sources, full and incremental loading, watermark management, SHA-256 checksum tracking, data validation, rejected-record quarantine, retry handling, and ingestion logging.

The pipeline is designed to improve data ingestion reliability and maintain traceability of ingestion operations.

**Note:** This implementation is a local Python-based simulation. It is not a deployed Azure Data Factory pipeline.

## 2. Objectives

- Build a reusable metadata-driven ingestion framework.
- Support CSV and JSON healthcare data sources.
- Implement full and incremental ingestion.
- Maintain source-specific watermarks.
- Track processed files using SHA-256 checksums.
- Validate incoming records before writing them to raw storage.
- Identify and quarantine invalid records.
- Implement retry handling and failure logging.
- Verify ingestion behaviour through automated and end-to-end testing.

## 3. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Ingestion pipeline development |
| Pandas / CSV / JSON | Data reading and processing |
| JSON | Source metadata and state management |
| SHA-256 | File checksum generation |
| Pytest | Automated testing |
| Git & GitHub | Version control |
| PowerShell | Local execution environment |

## 4. Data Sources Integrated

The ingestion framework supports seven healthcare data sources.

| Dataset | Initial Records | Load Type |
|---|---:|---|
| patients.csv | 5,000 | Incremental |
| appointments.csv | 15,000 | Incremental |
| visits.csv | 10,000 | Incremental |
| billing.csv | 6,000 | Incremental |
| payments.csv | 5,814 | Incremental |
| clinics.csv | 20 | Full |
| cdc_changes.json | 1,200 | CDC-configured |
| **Total** | **43,034** | |

The CDC-configured source is ingested as JSON data. Full CDC INSERT, UPDATE and DELETE event processing is not yet implemented.

## 5. Key Features Implemented

### 5.1 Metadata-Driven Ingestion

Created a reusable ingestion framework controlled through `config/source_metadata.json`.

Each source configuration defines:
- Source name
- File path
- File format
- Load type
- Watermark column
- Business key

This allows multiple datasets to use the same ingestion logic without implementing separate ingestion scripts for each source.

### 5.2 Full and Incremental Loading

Implemented two ingestion modes:

- **Full Load:** Reads and writes all valid records from the configured source.
- **Incremental Load:** Uses the configured watermark to identify records newer than the previously committed watermark.

An unchanged-source incremental test confirmed that previously ingested records were not written again.

### 5.3 Watermark Management

Implemented a watermark manager to maintain the latest successfully processed value for each incremental source.

Features:
- Read existing watermarks.
- Calculate the latest watermark from selected records.
- Commit the new watermark after successful ingestion.
- Avoid advancing the watermark when ingestion fails before commit.

### 5.4 SHA-256 Checksum Tracking

Implemented source-file checksum generation using SHA-256.

The ingestion ledger tracks processed checksums for each source to prevent unchanged files from being processed again.

### 5.5 Data Validation

Developed a reusable validation module in `src/data_validator.py`.

Validation checks include:
- Missing business keys.
- Duplicate business keys.
- Missing watermark values.
- Invalid watermark values.
- Non-finite numeric watermark values.
- Missing configured columns.

### 5.6 Rejected-Record Quarantine

Invalid records are separated from accepted records.

Rejected records are stored in a structured quarantine location:

`data/quarantine/source=<source_name>/ingest_date=<date>/`

Each rejected record includes:
- Original record data.
- Source row number.
- Rejection reasons.

Only accepted records are written to the raw ingestion layer.

### 5.7 Retry and Failure Handling

Implemented retry handling with a default maximum of two retries, allowing up to three attempts.

The pipeline records failed ingestion runs and prevents watermark and checksum commits when the injected failure occurs before those commits.

A subsequent successful retry was verified using an isolated test workspace.

### 5.8 Ingestion Logging

Implemented an ingestion ledger to track:
- Run ID.
- Source name.
- Source checksum.
- Load mode.
- Run status.
- Number of records read.
- Number of records validated.
- Number of records rejected.
- Number of records written.
- Previous and new watermarks.
- Output file details.
- Error information.

## 6. Project Structure

```text
carebridge_synthetic_data/
│
├── config/
│   └── source_metadata.json
│
├── src/
│   ├── ingestion.py
│   ├── data_validator.py
│   ├── watermark_manager.py
│   ├── ingestion_ledger.py
│   └── adf_pipeline.py
│
├── data/
│   ├── landing/
│   ├── raw/
│   ├── validated/
│   ├── curated/
│   ├── quarantine/
│   └── state/
│
├── reports/
├── logs/
├── tests/
│   ├── test_data_validator.py
│   └── test_ingestion.py
│
├── docs/
├── patients.csv
├── appointments.csv
├── visits.csv
├── billing.csv
├── payments.csv
├── clinics.csv
├── cdc_changes.json
├── .gitignore
└── README.md
```

## 7. Execution Instructions

### Prerequisites

- Python 3.10 or later
- Git
- PowerShell or terminal

### Step 1: Clone the repository

```bash
git clone <repository-url>
cd carebridge_synthetic_data
```

### Step 2: Create a virtual environment

```powershell
python -m venv .venv
```

### Step 3: Activate the environment

```powershell
.\.venv\Scripts\Activate.ps1
```

### Step 4: Install testing dependencies

```powershell
python -m pip install pytest
```

### Step 5: Run ingestion

Example: incremental ingestion of the patients dataset.

```powershell
python src/ingestion.py --source patients --mode incremental --config config/source_metadata.json
```

The source name and mode can be changed according to the metadata configuration.

### Step 6: Run automated tests

```powershell
python -m pytest -v
```

## 8. Testing and Verification

The implementation was tested using unit tests and isolated end-to-end test workspaces.

### Automated Test Results

| Test Module | Tests | Result |
|---|---:|---|
| Data Validator | 10 | Passed |
| Ingestion | 6 | Passed |
| **Total** | **16** | **16 Passed** |

### End-to-End Testing

The following scenarios were successfully verified:

1. Initial ingestion of all seven configured data sources.
2. Incremental idempotency – unchanged source files produced zero additional records.
3. Validation and quarantine – invalid records were rejected with recorded reasons.
4. Failure simulation – ingestion failed after raw write and before watermark commit.
5. Recovery verification – subsequent ingestion succeeded, committed the checksum and advanced the watermark.

### Validation and Quarantine Test

A controlled test with four patient records produced:

| Metric | Result |
|---|---:|
| Records read | 4 |
| Valid records | 1 |
| Rejected records | 3 |
| Records written | 1 |

The three rejected records covered missing business keys, duplicate business keys and invalid watermark values.

### Failure Recovery Test

A controlled failure test verified:

- Three failed attempts.
- No watermark advancement after failure.
- No checksum commitment after failure.
- Failed run recorded in the ingestion ledger.
- Successful subsequent retry.
- One record successfully written.
- Watermark and checksum committed after success.

## 9. Known Limitations and Future Improvements

The following improvements remain:

- Implement complete CDC event processing for INSERT, UPDATE and DELETE operations.
- Clean up orphan raw batch files generated by failed attempts.
- Improve atomic consistency between watermark and ingestion ledger commits.
- Implement concurrent ingestion protection.
- Strengthen healthcare-specific schema and business-rule validation.
- Complete integration with downstream curated data transformations.

## 10. Contribution Summary

Developed the core metadata-driven data ingestion and validation foundation for the CareBridge platform.

Key contributions:

- Integrated seven configured healthcare data sources with an initial ingestion volume of 43,034 records.
- Implemented reusable full and incremental ingestion logic.
- Developed watermark and SHA-256 checksum management.
- Implemented data validation and rejected-record quarantine.
- Added retry handling and ingestion execution logging.
- Created and executed 16 automated tests, all of which passed.
- Verified ingestion, idempotency, validation, quarantine and failure recovery through end-to-end experiments.

---

**Module Status:** Core ingestion, validation and recovery foundations implemented and tested.

**Project:** CareBridge – AI-Powered Autonomous Data Pipeline Recovery & Reliability Platform.
