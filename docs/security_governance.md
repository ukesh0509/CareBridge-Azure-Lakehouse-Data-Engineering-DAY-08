# CareBridge Security, Privacy & Governance Design

> [!IMPORTANT]
> **Disclaimer**: This is a training/hackathon project using 100% synthetic data. It is **not** a production healthcare compliance certification (HIPAA/DISHA/GDPR).

## 1. Deployed vs. Simulated Security Controls

| Control Area | Azure Production Design | Local Hackathon Simulation |
| :--- | :--- | :--- |
| Identity Provider | Microsoft Entra ID (Service Principals & Security Groups) | Role definitions in `config/access_policies.json` |
| Storage Authorization | Azure RBAC + ADLS Gen2 POSIX ACLs | `SecurityManager.check_access()` in `src/security.py` |
| Catalog & Column Security | Databricks Unity Catalog (`SELECT` on masked views) | `SecurityManager.project_for_role()` & `mask_patient_record()` |
| Secret Management | Azure Key Vault (`kv-carebridge-day08`) | Secret names referenced only; zero secrets in Git |
| Audit Logging | Azure Monitor / Log Analytics + Diagnostic Settings | Append-only JSONL log at `data/lakehouse/_metadata/security_audit.jsonl` |

---

## 2. Role-Based Access Control (RBAC) & ACL Matrix

Least-privilege separation of duties is enforced across four distinct identities:

| Role | Entra ID Principal | `landing/raw` | `validated/silver` | `curated/gold` | `quarantine` | `_metadata` | Unmasked PII |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `ingestion_service` | `sp-carebridge-adf-ingestion` | `rwx` | `---` | `---` | `rwx` | `rwx` | Yes |
| `transformation_engineer` | `sp-carebridge-databricks-etl` | `r-x` | `rwx` | `rwx` | `rwx` | `rwx` | Yes |
| `analytics_reader` | `grp-carebridge-bi-analysts` | `---` (DENIED) | `---` (DENIED) | `r-x` (Masked) | `---` (DENIED) | `---` | **No** |
| `security_auditor` | `grp-carebridge-governance-audit` | `---` (DENIED) | `r-x` (Masked) | `r-x` (Masked) | `r-x` | `r-x` | **No** |

### Denied Access Enforcement
When `analytics_reader` attempts to read `landing/raw` or `quarantine`, `SecurityManager.check_access()` raises `AccessDeniedError` and records a `DENY` entry in `security_audit.jsonl`.

---

## 3. Sensitive Patient Attribute Protection

In `patients.csv` and `cdc_changes.json`, `full_name` and `date_of_birth` are classified as `PII_RESTRICTED`:
- **Curated Analytics Views (`curated/gold`)**:
  - `full_name` is either **excluded** (`exclude_pii=True`) or replaced with a deterministic salted/hashed token (`REDACTED_<sha256_prefix>`).
  - `date_of_birth` is either **excluded** or masked to birth year only (`YYYY-**-**`).
- **`patient_id`** (synthetic surrogate key `PAT-00001`) is retained for visit frequency and SCD Type 2 joins.

---

## 4. Secrets Management (Azure Key Vault)

- Account keys, SAS tokens, service principal secrets, and SQL connection strings are **never** hardcoded in notebooks, Python modules, or JSON configs.
- In Azure, ADF Linked Services and Databricks Secret Scopes retrieve credentials from **Azure Key Vault (`kv-carebridge-day08`)** using Managed Identities:
  - `adls-sp-ingestion-client-id`
  - `databricks-pat-secret`
  - `azure-sql-admin-connstr`

---

## 5. Retention Policies & Audit Logging

Defined in `config/access_policies.json`:
- **`landing/raw`**: Hot (30 days) -> Cool (180 days) -> Archive (365 days) -> Delete (2,555 days / 7 years).
- **`validated/silver`**: 30-day Delta Lake time-travel retention; 90-day ADLS soft delete.
- **`curated/gold`**: 90-day Delta Lake time-travel retention.
- **Audit Logs (`_metadata/security_audit.jsonl`)**: Immutable 365-day retention capturing `timestamp`, `role`, `entra_principal`, `zone`, `action`, `decision` (`ALLOW`/`DENY`), and `reason`.
