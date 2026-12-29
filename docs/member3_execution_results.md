# CareBridge Day 08 — Member 3 execution results

**Contributor:** Nimmanapalli Ukesh Reddy  
**Role:** Databricks, PySpark and Delta Lake; data quality and reconciliation  
**Execution date:** 29 December 2026  
**Environment:** Local Azure lakehouse simulation, Docker Linux, Apache Spark 4.1.1, Delta Lake 4.2.0.

## Implemented work
- Immutable Bronze Delta snapshots from six shared synthetic CSV sources.
- Typed Silver transformations, deterministic latest-update deduplication, date/code normalization, critical validation and rejected-record quarantine.
- Business-key uniqueness, reference validation, count and exact decimal financial reconciliation.
- Gold publication gate with an explicit published snapshot pointer; Gold excludes patient names, dates of birth and payment references.
- Corrected full snapshot processing, verified idempotent rerun, schema drift rejection, controlled optional-field evolution and Spark join comparison.

## Actual execution results

| Scenario | Source | Accepted | Rejected | Valid superseded duplicates | Gate |
|---|---:|---:|---:|---:|---|
| Original | 44,562 | 43,987 | 25 | 550 | BLOCKED (expected) |
| Corrected | 44,547 | 43,997 | 0 | 550 | PASS |
| Corrected replay | 44,547 | 43,997 | 0 | 550 | PASS |
| Schema drift | Not processed | — | — | — | BLOCKED before Spark ingestion |
| Controlled schema evolution | 44,547 | 43,997 | 0 | 550 | PASS |

### Original failure and correction
15 appointment records had invalid/missing references, five bills had invalid negative net amounts, and five dependent payment records referenced rejected bills: 25 distinct critical rejected rows. Individual reason counts can overlap, because a row can violate several rules. The synthetic correction run withdrew 15 invalid appointments and recalculated five inconsistent bills from existing gross and discount values. It did not invent patient or clinic identities. Original source inputs were reported unchanged. After correction the five dependent payments were accepted.

### Corrected Silver record counts
| Dataset | Source | Accepted | Rejected | Duplicates |
|---|---:|---:|---:|---:|
| Clinics | 12 | 12 | 0 | 0 |
| Patients | 5,100 | 5,000 | 0 | 100 |
| Appointments | 16,285 | 15,985 | 0 | 300 |
| Visits | 11,000 | 11,000 | 0 | 0 |
| Billing | 6,150 | 6,000 | 0 | 150 |
| Payments | 6,000 | 6,000 | 0 | 0 |

All six datasets reconciled and passed business-key uniqueness. The same corrected batch returned REPLAY_VERIFIED for all 12 Bronze/Silver entries and seven Gold entries; the published counts and financial totals remained unchanged. Gold billing reconciliation is derived from facts, not an additional unique-source record count.

### Financial results (INR)
| Metric | Value |
|---|---:|
| Gross billing | 26,670,023.22 |
| Discounts | 2,751,410.42 |
| Net billing | 23,918,612.80 |
| All accepted payment amounts | 20,870,712.72 |
| Successful payments | 19,747,987.12 |
| Net balance | 4,170,625.68 |

| Reconciliation status | Bills |
|---|---:|
| Settled | 4,225 |
| Partially paid | 775 |
| Unpaid | 704 |
| Overpaid | 296 |

Payment status affects collected cash; all payment amounts are not treated as successful receipts. Business payment exceptions are preserved as analytics outcomes rather than mistaken for integration errors.

### Performance comparison
| Strategy | Physical plan | Joined rows | Median (seconds) | Three timings (seconds) |
|---|---|---:|---:|---|
| Shuffle | SortMergeJoin | 15,985 | 0.0950 | 0.7519; 0.0950; 0.0839 |
| Broadcast | BroadcastHashJoin | 15,985 | 0.1114 | 0.2855; 0.0919; 0.1114 |

Shuffle recorded the lower median on this small local workload. Broadcast avoids the large shuffle for a small dimension but was not faster in this measured trial. Results depend on workload, setup cost, warm-up and machine resources.

### Schema contract
Renaming appointment_datetime to appointment_time triggered SCHEMA_DRIFT and blocked the batch. An explicitly authorized optional source_note column was retained in Bronze and excluded from the predefined Silver business schema. The evolved snapshot passed with identical counts and net amounts. The last successful demo publication points to schema_evolution; consumers must use the publication pointer, not combine snapshots. The corrected snapshot remains available separately.

## Integration and limitations
This is a local simulation with actual Delta Lake storage, not an Azure service deployment or production healthcare system. Full snapshot rebuild is deterministic and idempotent; Member 2 is responsible for ingestion orchestration/checkpointing, Member 4 for CDC and SCD2 and Member 5 for analytics/testing integration. Individual execution does not independently establish that all team integrations or all project-wide acceptance tests have passed.

## Evidence
Original exported reports are preserved in `reports/member3/<run_id>/`. Six explanatory report-derived graphics are in `docs/screenshots/member3/`; they are not direct screenshots from the user's computer. The testing report and handoff document provide verification and run instructions.
