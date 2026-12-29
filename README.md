# CareBridge – AI-Powered Autonomous Data Pipeline Recovery & Reliability Platform

## 1. Project Overview

CareBridge is an AI-powered data pipeline recovery and reliability platform designed to improve the reliability, observability, and recoverability of data engineering workflows.

The platform brings together data ingestion, data validation, pipeline monitoring, incident detection, AI-assisted root-cause analysis, business impact assessment, recovery planning, controlled recovery simulation, and post-recovery verification.

Modern data pipelines can experience incomplete loads, duplicate records, payment reconciliation mismatches, schema changes, late-arriving data, and data-quality failures. These issues can affect the accuracy of downstream analytics and business reports.

CareBridge aims to identify these problems using pipeline metadata, execution logs, data-quality results, and reconciliation evidence. It provides structured incident information and recommends safe recovery actions while maintaining human approval for state-changing recovery simulations.

The platform is developed using Python-based components and local synthetic datasets. Its architecture is designed to support future cloud integration.

**Important:** The current implementation is a local development and simulation environment. It is not a deployed Azure production platform.

---

## 2. Project Objectives

The main objectives of CareBridge are:

- Develop a reusable data ingestion framework.
- Support multiple structured data sources.
- Implement full and incremental data loading.
- Maintain ingestion state using watermarks and execution ledgers.
- Validate incoming records and isolate invalid data.
- Monitor pipeline runs, execution logs, and data-quality results.
- Detect common pipeline incidents using deterministic rules.
- Provide AI-assisted root-cause explanations based on available evidence.
- Calculate business impact using deterministic logic.
- Recommend safe and ordered recovery actions.
- Require human approval before simulated state-changing operations.
- Execute controlled recovery simulations using local data.
- Verify recovery results using before-and-after metrics.
- Maintain execution history and audit information through the dashboard.

---

## 3. Overall Architecture

CareBridge follows a modular architecture that connects data ingestion, pipeline observability, incident analysis, recovery planning, and dashboard reporting.

### High-Level Workflow

```text
                 DATA SOURCES
                       |
                       v
          DATA INGESTION AND VALIDATION
                       |
                       v
             LANDING / RAW STORAGE
                       |
                       v
          PIPELINE MONITORING & LOGS
                       |
                       v
           DETERMINISTIC INCIDENT
                 DETECTION
                       |
                       v
             AI ROOT-CAUSE ASSISTANT
                       |
                       v
           BUSINESS IMPACT ASSESSMENT
                       |
                       v
               RECOVERY PLANNER
                       |
                       v
             HUMAN APPROVAL GATE
                       |
                       v
            RECOVERY SIMULATION
                 (STAGING)
                       |
                       v
          POST-RECOVERY VERIFICATION
                       |
                       v
           DASHBOARD & AUDIT HISTORY
```

### Main Architecture Components

| Component | Responsibility |
|---|---|
| Data Sources | Provide synthetic source datasets and pipeline evidence |
| Ingestion Layer | Read, configure, and process incoming datasets |
| Validation Layer | Identify invalid, duplicate, or incomplete records |
| Storage Layer | Maintain landing, raw, quarantine, and state data |
| Observability Engine | Collect pipeline runs, task metrics, and logs |
| Incident Detection | Identify pipeline issues using deterministic rules |
| AI Diagnosis | Explain likely causes using available evidence |
| Impact Assessment | Calculate affected records and business metrics |
| Recovery Planner | Recommend safe recovery steps |
| Approval Workflow | Require explicit user approval for simulated actions |
| Recovery Simulator | Execute approved local recovery operations |
| Verification Engine | Compare results before and after recovery |
| Dashboard | Display incidents, metrics, recovery status, and audit history |

---

## 4. Data Sources and Input Files

The platform uses synthetic datasets for development, testing, and recovery demonstrations.

### 4.1 Healthcare Data Ingestion Sources

The ingestion module is configured for seven healthcare-related data sources.

| Dataset | Format | Loading Configuration |
|---|---|---|
| Patients | CSV | Incremental |
| Appointments | CSV | Incremental |
| Visits | CSV | Incremental |
| Billing | CSV | Incremental |
| Payments | CSV | Incremental |
| Clinics | CSV | Full |
| CDC Changes | JSON | CDC-configured |

The initial healthcare dataset contains 43,034 records.

Source-specific configuration is maintained in:

`config/source_metadata.json`

### 4.2 Pipeline Monitoring and Incident Evidence

The recovery and reliability modules are designed to work with structured pipeline evidence, such as:

| Input File | Purpose |
|---|---|
| `pipeline_runs.csv` | Pipeline execution status and row counts |
| `pipeline_tasks.csv` | Task-level execution metrics |
| `pipeline_logs.csv` | Pipeline warnings, errors, and messages |
| `data_quality_results.csv` | Validation results and failed checks |
| `pipeline_config.json` | Source configuration and recovery settings |
| Schema contract | Expected column names and data types |

Additional synthetic business datasets can be used for incident scenarios involving orders, payments, and inventory.

The healthcare ingestion datasets and the recovery scenario inputs serve different purposes within the overall platform.

---

## 5. Data Ingestion and Validation Module

The ingestion module provides a metadata-driven framework for processing multiple source datasets.

### Key Features

- CSV and JSON file processing.
- Metadata-based source configuration.
- Full and incremental ingestion.
- Watermark-based record selection.
- SHA-256 source checksum tracking.
- Ingestion execution history.
- Business-key validation.
- Watermark validation.
- Quarantine handling for rejected records.
- Retry and failure simulation.

### Main Components

| Component | Purpose |
|---|---|
| `ingestion.py` | Main ingestion execution logic |
| `data_validator.py` | Record validation |
| `watermark_manager.py` | Watermark state management |
| `ingestion_ledger.py` | Checksum and execution tracking |
| `adf_pipeline.py` | Local orchestration wrapper |
| `source_metadata.json` | Source-specific ingestion configuration |

### Data Processing Flow

```text
Source Files
     |
     v
Metadata Configuration
     |
     v
Source Reading
     |
     v
Checksum Calculation
     |
     v
Incremental Filtering
     |
     v
Data Validation
     |
     +--------------------+
     |                    |
     v                    v
Valid Records       Rejected Records
     |                    |
     v                    v
Raw Storage         Quarantine
     |
     v
Watermark and Ledger Update
```

---

## 6. Pipeline Observability

The observability module focuses on understanding pipeline execution and identifying abnormal behavior.

It uses available pipeline run metadata, task-level metrics, and execution logs.

### Key Monitoring Information

- Pipeline name and run ID.
- Execution start and end times.
- Pipeline status.
- Task execution status.
- Rows read and written.
- Rejected record counts.
- Execution duration.
- Failed pipeline stages.
- Error messages and error codes.

The objective is to provide a consolidated view of pipeline execution and make failures easier to investigate.

---

## 7. Deterministic Incident Detection

The incident detection component uses predefined rules and evidence to identify pipeline reliability problems.

The platform is designed around six incident categories.

| Incident ID | Incident Type | Description |
|---|---|---|
| INC-01 | Partial Pipeline Load | Records are read but only a portion is successfully loaded |
| INC-02 | Duplicate Batch | Reprocessing creates duplicate business records |
| INC-03 | Payment Reconciliation Mismatch | Order and payment records or totals do not match |
| INC-04 | Schema Drift | Incoming column names or data types differ from the expected schema |
| INC-05 | Late-Arriving Data | Records arrive with event timestamps earlier than the committed watermark |
| INC-06 | Data-Quality Threshold Breach | Invalid records exceed configured quality thresholds |

### Incident Severity

Incidents can be classified using severity levels:

- Critical
- High
- Medium
- Low

Severity should be based on documented detection conditions and available evidence.

Each incident should include its incident ID, affected pipeline stage, supporting evidence, severity, and current status.

---

## 8. AI-Assisted Root-Cause Analysis

The AI diagnosis component is intended to assist with understanding detected incidents.

It uses relevant evidence such as:

- Pipeline error messages.
- Failed validation rules.
- Row-count differences.
- Execution metrics.
- Schema differences.
- Reconciliation results.

### Expected AI Output

The diagnosis should provide:

1. Incident summary.
2. Supporting evidence.
3. Likely root cause.
4. Recommended diagnostic checks.
5. Suggested recovery actions.
6. Risks and confidence information.

AI-generated explanations are advisory. Numeric calculations, validation, incident detection, and recovery verification should remain deterministic.

The platform should continue to provide deterministic incident detection and monitoring when the AI service is unavailable.

---

## 9. Business Impact Assessment

The business impact component calculates the operational effect of detected incidents.

Example metrics include:

- Missing order records.
- Duplicate business records.
- Payment reconciliation variance.
- Affected products or records.
- Delayed records.
- Data-quality failure counts.
- Downstream dashboard metrics at risk.

Numeric impact values should be calculated using Python or SQL rather than generated by the AI model.

---

## 10. Recovery Recommendation Planner

The recovery planner prepares ordered recovery steps based on the incident type and available evidence.

Each recommended action should contain:

| Field | Description |
|---|---|
| Action | Proposed recovery operation |
| Purpose | Why the action is required |
| Preconditions | Conditions that must be satisfied |
| Expected Result | Expected outcome |
| Risk | Possible side effects |
| Rollback | Containment or rollback approach |
| Approval | Whether human approval is required |

The recovery planner separates safe diagnostic operations from actions that modify simulated data.

---

## 11. Human Approval Workflow

CareBridge follows an approval-controlled recovery approach.

State-changing recovery simulations must not execute without explicit user approval.

The approval workflow is designed to:

- Display the proposed recovery plan.
- Explain the action and its purpose.
- Show preconditions and risks.
- Allow the user to approve or reject the action.
- Record the approval decision.
- Maintain an execution history.

The AI component must not directly execute SQL, shell commands, or pipeline operations.

---

## 12. Recovery Simulation

The recovery simulation component demonstrates controlled recovery using local staging or recovery outputs.

Examples of recovery operations include:

- Handling incomplete batches.
- Removing duplicate records from a staging dataset.
- Quarantining invalid records.
- Replaying eligible data into a temporary target.
- Preparing a controlled backfill for late-arriving records.

The simulation should preserve original input data and write recovery results to a separate location.

Only approved operations should be executed.

---

## 13. Post-Recovery Verification

After a recovery simulation, the verification component reruns relevant checks and compares the results.

### Verification Metrics

- Records before recovery.
- Records after recovery.
- Duplicate count.
- Rejected record count.
- Missing record count.
- Reconciliation variance.
- Pipeline execution status.
- Data-quality status.

### Recovery Status

| Status | Meaning |
|---|---|
| Resolved | Verification checks indicate the issue is resolved |
| Partially Resolved | Some issues remain |
| Unresolved | The recovery did not resolve the issue |
| Needs Investigation | Available evidence is insufficient |

The verification result should include before-and-after evidence.

---

## 14. Dashboard and Audit History

The project includes a Streamlit-based recovery and monitoring interface.

The dashboard is designed to provide access to important operational views.

### Dashboard Sections

| Section | Purpose |
|---|---|
| Overview | High-level pipeline and incident summary |
| Incidents | Display detected incidents and evidence |
| Recovery Planner | Display proposed recovery actions |
| Approval Center | Manage approval decisions |
| Simulator | Execute approved local recovery simulations |
| Verification | Review before-and-after results |
| Audit History | View recorded recovery activities |

Plotly can be used for interactive charts and metric visualizations.

The dashboard helps users understand pipeline issues, review recovery plans, and track the outcome of simulated recovery operations.

---

## 15. Five Team Contribution Areas

The platform is organized into five major functional areas to support collaborative development.

| Team Area | Primary Responsibilities |
|---|---|
| Member 1 – Data Ingestion & Validation | Source ingestion, metadata configuration, validation, quarantine, watermark and checksum management |
| Member 2 – Data Reliability & Processing | Pipeline metrics, deterministic incident rules, data-quality checks, duplicate detection, reconciliation |
| Member 3 – AI Diagnosis & Analytics | Evidence-based root-cause explanations, structured AI output, business impact insights |
| Member 4 – Recovery & Dashboard | Recovery planner, approval workflow, simulation, post-recovery verification, Streamlit dashboard |
| Member 5 – Testing, Audit & Integration | Test automation, audit history, recovery effectiveness scorecard, integration support, documentation |

These are functional responsibility areas. Actual individual ownership should be updated to match the modules each team member has implemented.

---

## 16. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Core application and pipeline logic |
| Pandas | Data processing and analysis |
| SQL | Data validation and reconciliation where implemented |
| Pytest | Automated testing |
| Streamlit | Dashboard and user interface |
| Plotly | Data visualization |
| JSON | Configuration and state management |
| CSV | Synthetic input and output datasets |
| SHA-256 | Source checksum generation |
| Git | Version control |
| Azure Data Factory | Reference architecture for future orchestration |

The current implementation uses local Python-based components. Cloud services are architectural targets, not confirmed deployed services.

---

## 17. Project Directory Structure

The following is a logical project structure. Actual filenames and folders should be aligned with the current repository.

```text
CareBridge/
│
├── config/
│   ├── source_metadata.json
│   └── pipeline_config.json
│
├── data/
│   ├── landing/
│   ├── raw/
│   ├── validated/
│   ├── curated/
│   ├── quarantine/
│   ├── state/
│   └── recovery/
│
├── src/
│   ├── ingestion.py
│   ├── data_validator.py
│   ├── watermark_manager.py
│   ├── ingestion_ledger.py
│   └── adf_pipeline.py
│
├── recovery/
│   ├── incident_detection/
│   ├── ai_diagnosis/
│   ├── impact_assessment/
│   ├── recovery_planner/
│   ├── simulation/
│   └── verification/
│
├── dashboard/
│   └── Streamlit interface components
│
├── tests/
│   ├── test_data_validator.py
│   └── test_ingestion.py
│
├── reports/
├── logs/
├── docs/
│
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 18. Installation and Setup

### Prerequisites

- Python 3.10 or later.
- Git.
- Visual Studio Code or another Python editor.
- Windows PowerShell or a compatible terminal.

### Step 1: Clone the repository

```bash
git clone <repository-url>
```

### Step 2: Navigate to the project directory

```bash
cd <project-directory>
```

### Step 3: Create a virtual environment

```bash
python -m venv .venv
```

### Step 4: Activate the virtual environment

For Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

### Step 5: Install dependencies

```bash
python -m pip install -r requirements.txt
```

Ensure that the dependency file contains the packages required by the modules being run, such as Pandas, Pytest, Streamlit, and Plotly.

---

## 19. Running the Data Ingestion Module

Run all configured sources:

```bash
python src/ingestion.py --source all --mode incremental
```

Run a specific source:

```bash
python src/ingestion.py --source patients --mode incremental
```

Run the pipeline again to verify incremental behavior:

```bash
python src/ingestion.py --source all --mode incremental
```

### Failure Simulation

```bash
python src/ingestion.py --source patients --mode incremental --fail-after-write
```

This option injects a failure after raw data writing and before watermark commitment.

The experiment can be used to verify the watermark and checksum state after failure.

---

## 20. Running the Dashboard

Install the dashboard dependencies if they are not already included:

```bash
python -m pip install streamlit plotly pandas
```

Start the dashboard using the actual Streamlit application entry-point file in the repository:

```bash
streamlit run <dashboard-entry-file.py>
```

Replace the placeholder with the correct dashboard filename.

---

## 21. Running Automated Tests

Run the complete test suite:

```bash
python -m pytest tests -v
```

The ingestion module's verified automated test result is:

```text
16 passed in 1.02s
```

Additional dashboard, incident detection, recovery, and integration test results should be documented separately when verified.

---

## 22. Testing and Verification Strategy

The project uses multiple levels of testing.

### Unit Testing

Tests individual components such as:

- Data validation.
- Watermark management.
- Checksum tracking.
- Ingestion ledger operations.
- Recovery planning and verification components where applicable.

### End-to-End Testing

Tests complete workflows such as:

- Full ingestion.
- Incremental idempotency.
- Invalid record quarantine.
- Failure simulation.
- Recovery and watermark verification.

### Recovery Testing

The wider platform is designed to verify:

- Partial pipeline recovery.
- Duplicate batch handling.
- Payment reconciliation.
- Schema drift detection.
- Late-arriving data handling.
- Data-quality threshold breaches.

Each scenario should be supported by input evidence, expected outcomes, and recorded verification results.

---

## 23. Safety and Reliability Principles

CareBridge follows these design principles:

1. Preserve original source data.
2. Use deterministic code for numeric calculations and validation.
3. Require evidence before identifying an incident.
4. Label uncertain root-cause explanations as hypotheses.
5. Do not allow AI to directly execute operational commands.
6. Require human approval for simulated state-changing actions.
7. Maintain recovery execution and approval history.
8. Store recovery outputs separately from original inputs.
9. Verify recovery using before-and-after metrics.
10. Avoid storing credentials or API keys in source control.

---

## 24. Current Implementation Status

### Verified Ingestion Capabilities

- Metadata-driven ingestion for seven configured healthcare data sources.
- CSV and JSON processing.
- Full and incremental loading.
- Watermark management.
- SHA-256 checksum tracking.
- Business-key and watermark validation.
- Quarantine handling.
- Retry and failure simulation.
- Ingestion execution logging.
- Automated tests.

### Verified Ingestion Results

| Metric | Result |
|---|---:|
| Configured data sources | 7 |
| Initial full ingestion volume | 43,034 records |
| Automated tests passed | 16/16 |
| Validation experiment records | 4 |
| Accepted validation records | 1 |
| Rejected validation records | 3 |
| Failure simulation attempts | 3 |
| Successful recovery retry attempts | 1 |

The failure experiment confirmed that the watermark and checksum were not committed during the injected failure and were committed after the subsequent successful retry.

The experiment also identified orphan raw batch files from the failed attempt. Cleanup remains a future improvement.

### Recovery and Dashboard Work

The recovery and user-interface work includes approval-controlled recovery planning, local staging simulations, post-recovery verification, incident monitoring, and dashboard functionality.

The recovery interface includes Overview, Incidents, Recovery Planner, Approval Center, Simulator, Verification, and Audit History sections.

Further project-level validation and integration should be documented as those components are tested.

---

## 25. Known Limitations and Future Enhancements

The following improvements remain important for the wider platform:

- Complete CDC INSERT, UPDATE, and DELETE processing.
- Orphan raw batch cleanup after failed ingestion.
- Stronger consistency between watermark and ledger updates.
- Concurrent ingestion protection.
- Expanded healthcare-specific validation rules.
- Complete curated data transformations.
- Further integration between ingestion, incident detection, AI diagnosis, and recovery.
- Expanded recovery scenario testing.
- Additional test automation and audit reporting.
- Integration with actual Azure services.
- Production-grade monitoring, security, and deployment configuration.

---

## 26. Expected Project Outcomes

CareBridge aims to provide a unified environment for data pipeline reliability and recovery.

The expected outcomes include:

- Improved visibility into pipeline execution.
- Early identification of data pipeline incidents.
- Evidence-based root-cause investigation.
- Clear understanding of business impact.
- Safe and controlled recovery recommendations.
- Human-approved recovery simulations.
- Verification of recovery effectiveness.
- Better tracking of pipeline reliability and data quality.

---

## 27. Conclusion

CareBridge brings together data engineering, pipeline reliability, AI-assisted analysis, and controlled recovery into a modular platform.

The project establishes a foundation for processing synthetic data, validating records, monitoring pipeline execution, identifying incidents, assessing impact, and testing recovery workflows.

Its modular architecture supports collaboration across ingestion, reliability, AI diagnosis, recovery, dashboard development, and testing.

The current local implementation provides a foundation for further integration and improvement toward a more complete autonomous data pipeline recovery and reliability platform.

---

## 28. Contributors

| Team Member | Contribution Area |
|---|---|
| Member 1 | Data Ingestion and Validation |
| Member 2 | Data Reliability and Processing |
| Member 3 | AI Diagnosis and Analytics |
| Member 4 | Recovery and Dashboard |
| Member 5 | Testing, Audit and Integration |

Update the contributor names and responsibility descriptions according to the actual work completed by each member.

---

**Project:** CareBridge – AI-Powered Autonomous Data Pipeline Recovery & Reliability Platform

**Documentation:** README.md

**Implementation Environment:** Local Python Development Environment
