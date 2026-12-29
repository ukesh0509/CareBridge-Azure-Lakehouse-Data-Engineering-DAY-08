# CareBridge – Metadata-Driven Data Ingestion Pipeline

## 1. Project Overview

CareBridge is a metadata-driven data ingestion project implemented using Python. It provides a local simulation of an Azure Data Factory (ADF)-style ingestion workflow for healthcare-related synthetic datasets.

The pipeline supports full and incremental ingestion, watermark management, ingestion tracking, checksum-based duplicate prevention, retry handling, and failure injection.

The implementation is designed to demonstrate reliable data ingestion and pipeline execution without requiring deployed Azure services.

## 2. Project Objectives

- Build a metadata-driven ingestion framework.
- Support multiple CSV and JSON source datasets.
- Implement incremental ingestion using watermarks.
- Maintain ingestion execution history using a ledger.
- Prevent duplicate processing using source checksums.
- Implement retry handling for ingestion failures.
- Preserve watermark consistency when ingestion fails.
- Generate ingestion and pipeline execution reports.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Ingestion pipeline implementation |
| Pandas | Data reading and processing |
| JSON | Configuration and state management |
| CSV | Source data and execution reports |
| Pytest | Automated testing |
| Git | Version control |
| Azure Data Factory | Target architecture reference |

## 4. Source Datasets

The project processes seven synthetic healthcare datasets:

| Dataset | Format | Ingestion approach |
|---|---|---|
| Patients | CSV | Incremental |
| Appointments | CSV | Incremental |
| Visits | CSV | Incremental |
| Billing | CSV | Incremental |
| Payments | CSV | Incremental |
| Clinics | CSV | Full load |
| CDC Changes | JSON | Incremental |

Source-specific ingestion settings are maintained in:

`config/source_metadata.json`

The configuration defines source information, watermark columns, business keys, and ingestion behaviour.

## 5. Project Structure

```text
carebridge_synthetic_data/
│
├── config/
│   └── source_metadata.json
│
├── data/
│   ├── landing/
│   ├── raw/
│   ├── validated/
│   ├── curated/
│   ├── quarantine/
│   └── state/
│       ├── watermarks.json
│       └── ingestion_ledger.json
│
├── docs/
│   └── adf_design.md
│
├── reports/
│   ├── ingestion_report.csv
│   └── pipeline_run_log.csv
│
├── src/
│   ├── ingestion.py
│   ├── ingestion_ledger.py
│   ├── watermark_manager.py
│   └── adf_pipeline.py
│
├── tests/
│   └── test_ingestion.py
│
├── appointments.csv
├── billing.csv
├── cdc_changes.json
├── clinics.csv
├── patients.csv
├── payments.csv
├── visits.csv
│
├── requirements.txt
├── .gitignore
└── README.md
```

## 6. Pipeline Architecture

The local ingestion workflow follows these stages:

1. Read source metadata and ingestion configuration.
2. Identify the requested source datasets.
3. Read source files and calculate their SHA-256 checksums.
4. Copy source extracts into the landing directory.
5. Apply watermark-based selection for incremental sources.
6. Write ingestion batches into partitioned raw storage.
7. Update watermarks after successful raw writes.
8. Record ingestion execution details in the ledger.
9. Generate reports from the execution ledger.

### Data flow

```text
Source CSV / JSON Files
          |
          v
Metadata Configuration
          |
          v
Python Ingestion Runner
          |
          v
      Landing Layer
          |
          v
 Incremental Selection
    Using Watermarks
          |
          v
       Raw Layer
          |
          v
 Watermark Management
          |
          v
   Ingestion Ledger
          |
          v
   Execution Reports
```

## 7. Key Components

### ingestion.py

Main ingestion runner responsible for:
- Reading source configuration.
- Processing CSV and JSON datasets.
- Calculating source checksums.
- Applying incremental watermark filters.
- Writing raw ingestion batches.
- Updating ingestion state.
- Handling retries and injected failures.

### watermark_manager.py

Responsible for reading and maintaining source watermarks used by incremental ingestion.

### ingestion_ledger.py

Maintains ingestion execution history, including:
- Run identifiers.
- Source names.
- Execution status.
- Attempt counts.
- Records read and written.
- Watermark information.
- Error details.

### adf_pipeline.py

Contains the local ADF-oriented pipeline component.

### test_ingestion.py

Contains automated tests for watermark management and duplicate-checksum prevention.

## 8. Setup Instructions

### Prerequisites

- Python 3.10 or later.
- Git.
- Windows PowerShell or another compatible terminal.

### Step 1: Navigate to the project

```powershell
cd E:\Placement\HCL\Hackthon\H8\carebridge_synthetic_data
```

### Step 2: Create a virtual environment

```powershell
python -m venv .venv
```

### Step 3: Activate the environment

```powershell
.\.venv\Scripts\Activate.ps1
```

### Step 4: Install dependencies

```powershell
python -m pip install -r requirements.txt
```

## 9. Running the Pipeline

### Run all sources

```powershell
python src/ingestion.py --source all --mode incremental
```

### Run a specific source

```powershell
python src/ingestion.py --source patients --mode incremental
```

### Run the pipeline again

```powershell
python src/ingestion.py --source all --mode incremental
```

When source data has not changed and watermarks are already up to date, incremental ingestion should not write previously processed records again.

## 10. Failure Injection and Validation

The pipeline supports an intentional failure test.

Run:

```powershell
python src/ingestion.py --source patients --mode incremental --fail-after-write
```

This injects a failure after the raw write and before watermark commit.

The implementation retries the failed operation and records the final failure in the ingestion ledger.

Check the watermark state:

```powershell
Get-Content .\data\state\watermarks.json
```

The watermark should remain unchanged when the injected failure occurs before its commit.

Run normal ingestion again to verify that the pipeline can execute successfully after the failure test.

**Note:** This test validates failure handling and watermark safety. A separate non-empty replay test is needed to demonstrate recovery and reprocessing of records that were not previously committed.

## 11. Running Automated Tests

Execute:

```powershell
python -m pytest tests -v
```

The current test suite covers:

- Watermark commit and read operations.
- Ingestion ledger duplicate-checksum prevention.

Latest recorded test result:

```text
2 passed
```

## 12. Reports and Monitoring

The pipeline execution history is maintained in:

`data/state/ingestion_ledger.json`

Two CSV reports are generated from the ledger:

**ingestion_report.csv**

Contains detailed ingestion information, including source, execution status, attempts, row counts, and watermark details.

**pipeline_run_log.csv**

Contains execution history, status, attempt counts, record counts, and error information.

Report directory:

`reports/`

## 13. Version Control

The project uses Git for version control.

Initialize the repository:

```powershell
git init
```

Check changes:

```powershell
git status
```

Stage changes:

```powershell
git add .
```

Commit changes:

```powershell
git commit -m "Update CareBridge ingestion pipeline documentation"
```

## 14. Current Implementation Status and Limitations

Implemented and validated:

- Metadata-driven ingestion for seven sources.
- CSV and JSON source handling.
- Landing and raw data storage.
- Incremental ingestion using watermarks.
- Ingestion ledger and checksum tracking.
- Retry handling and failure injection.
- Watermark safety validation.
- CSV execution reports.
- Automated tests.

Current limitations:

- The implementation runs locally using Python.
- Azure Data Factory services have not been deployed.
- Azure cloud storage and production orchestration are not configured.
- The current automated tests cover two core behaviours.
- Non-empty failed-batch replay requires additional validation.

## 15. Conclusion

CareBridge demonstrates a metadata-driven ingestion framework for synthetic healthcare data. It provides a foundation for understanding incremental ingestion, watermark management, execution tracking, duplicate prevention, and failure handling.

The project can serve as a starting point for implementing a cloud-based ingestion architecture using Azure Data Factory and Azure storage services.