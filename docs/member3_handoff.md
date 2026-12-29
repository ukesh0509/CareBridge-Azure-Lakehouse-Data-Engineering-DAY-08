# CareBridge Day 08 — Member 3, PySpark & Delta Lake quality
**Contributor:** Nimmanapalli Ukesh Reddy  
**Implementation:** local Azure simulation; Apache Spark 4.1.1 and Delta Lake 4.2.0, not deployed Azure.

## Integration contract and responsibilities
Run from the repository root. The six CSV schemas exactly match Member 1's raw inputs. Member 2 can hand off a complete, checksum-verified Bronze batch by resolving its six landed CSV files into one read-only input directory with original file names. No ingestion manifest advancement is performed by this module. Member 4 owns CDC/SCD2 and incremental event ordering; Member 5 consumes only the Gold snapshot named by the publication pointer. This module implements deterministic full-snapshot upsert (one current row per business key); it does not append snapshots together, process CDC events, or implement SCD2. The output root is intentionally isolated from other members' lakehouse paths.

## Run in Windows CMD
Start Docker Desktop. Run these lines individually, stopping on unexpected errors.
```cmd
set "CBOUT=%USERPROFILE%\Documents\CareBridge_Member3_Results"
python tests\test_member3_contract.py
scripts\run_member3_docker.cmd --input /work/data/raw --batch-id original --expect BLOCKED
python scripts\prepare_member3_demo.py --input data/raw --output "%CBOUT%\corrected"
scripts\run_member3_docker.cmd --input /results/corrected --batch-id corrected --expect PASS --performance
scripts\run_member3_docker.cmd --input /results/corrected --batch-id corrected --expect PASS
python scripts\prepare_member3_demo.py --input "%CBOUT%\corrected" --output "%CBOUT%\schema_drift" --scenario schema-drift
scripts\run_member3_docker.cmd --input /results/schema_drift --batch-id schema_drift --expect SCHEMA_DRIFT
```
The wrapper persists downloaded Maven artifacts in a named Docker volume and keeps the project mount read-only. It uses a container-local root user solely for writable cache/output permissions. No cloud resources or credentials are used. Corrections / drift scenario directories must be newly created; reuse the already prepared inputs rather than recreate them. A failed gate with the expected result returns exit 0 to indicate the **test** passed, not that Gold was published.

Optional controlled evolution proof:
```cmd
python scripts\prepare_member3_demo.py --input "%CBOUT%\corrected" --output "%CBOUT%\schema_evolution" --scenario schema-evolution
scripts\run_member3_docker.cmd --input /results/schema_evolution --batch-id schema_evolution --expect PASS --allow-source-note
```
The optional, explicitly allowlisted appointment source_note field stays in Bronze only. Incompatible changes (including missing/renamed columns) fail closed. Type violations become rejected rows rather than silently changing Silver data types. Schema changes outside the allowlist require a new reviewed contract.

## Rules and decisions
- Normalize ID casing/space, code casing, dashes/spaces, exact decimal amounts and supported date/time formats. Date ranges: DOB 1900–2100, other dates 2020–2100 (synthetic training range); registration cannot precede DOB.
- Critical: missing business/reference keys, unknown referenced IDs, invalid dates/status/financial amounts, billing arithmetic discrepancies, visit/appointment relationship mismatch. Inactive clinics remain valid historical references, not automatic rejects.
- Validate each row before deduplication, so invalid superseded rows are still quarantined. Valid duplicates are warnings; select latest updated_at, then stable SHA-256 hash. For sources without an update timestamp, hash resolves ties deterministically (not a claim of source precedence).
- Count reconciliation: source rows = accepted + rejected + valid superseded; Silver readback equals accepted; one unique business key per table. Source financial total of parseable amounts = accepted + rejected + superseded. Net financial totals are exact decimals; invalid unparseable amounts remain in raw quarantine payload, not counted as zero-valued valid amounts.
- Late-update proxy is the number of accepted keys with a strictly earlier valid superseded version; this is not an ingestion watermark. Member 2/4 provide actual event arrival and CDC ordering.
- Gold gate blocks publication when critical rows exist or reconciliation fails. Valid Silver remains available. Gold retains previously published successful snapshot; no new pointer is written on failure. Payment mismatch statuses (unpaid/partial/overpaid) are business exceptions, not automatically integrity failures; payment totals count successful payments only and reconcile exactly across billing join. Billing corrections report prior/latest net and change.
- The synthetic correction exercise withdraws bad appointment rows without guessing a real identity and recalculates five inconsistent net amounts from gross minus discount. Original source files remain unchanged. No claim that these corrections would be appropriate without real-world approval.
- Gold excludes patient names, dates of birth, and payment references. Bronze, Silver and quarantine are restricted. Use Member 1's simulated role/access configuration; no actual Azure IAM enforcement here. Do not commit raw quarantine payloads to reports.
- Partition Silver by month for transaction data, source system for patients; clinics unpartitioned. Spark performance comparison uses controlled broadcast vs shuffle join with matching aggregates and three timings; timings depend on hardware.

## Outputs under CBOUT
- lakehouse/landing/bronze_delta/<batch>/<dataset>: original string fields in Delta.
- lakehouse/validated/silver/<batch>/<dataset>: normalized, deduplicated, source filename, batch ID, source row hash (restricted).
- lakehouse/quarantine/<batch>/<dataset>: raw JSON, reason, record key, source file/batch (restricted).
- lakehouse/curated/gold/<batch>/: dim_clinics, dim_patients, fact_appointments, fact_visits, fact_billing, fact_payments, billing_reconciliation.
- lakehouse/_metadata/member3_published_gold.json: active Gold path; consumers must honor this pointer. Never scan all batch folders as one dataset. Single-writer local pipeline; publication is pointer-based and not a distributed multi-table transaction.
- reports/<batch>_<UTC timestamp>/: quality scorecard, financial reconciliation, snapshot modes, source manifest, reason summaries, billing adjustments, gate result; on pass, Gold tables and billing status summaries; with --performance, execution plans and comparison.
- corrected/correction_audit.json: individual synthetic source corrections.

Batch IDs bind to immutable input file manifests. Exact reruns compare both directions using Delta readback, do not append rows, and report REPLAY_VERIFIED. A different source snapshot needs a different batch ID. Failed partially created tables can be resumed when complete snapshots exist; a damaged incomplete table must be inspected and isolated before retrying with a fresh output root/batch ID. This is batch snapshot simulation, not production concurrency or incremental merge of partial deliveries.

## Reference expectations (independent CSV analysis, not Spark execution)
| Dataset | Original input | Original accepted | Original critical rejects | Original duplicates | Corrected accepted |
|---|---:|---:|---:|---:|---:|
| Clinics | 12 | 12 | 0 | 0 | 12 |
| Patients | 5100 | 5000 | 0 | 100 | 5000 |
| Appointments | 16300 | 15985 | 15 | 300 | 15985 |
| Visits | 11000 | 11000 | 0 | 0 | 11000 |
| Billing | 6150 | 5995 | 5 | 150 | 6000 |
| Payments | 6000 | 5995 | 5 | 0 | 6000 |
| Total | 44562 | 43987 | 25 | 550 | 43997 |

Corrected input 44,547; 550 superseded; zero expected critical rejects. Corrected net billing 23,918,612.80; successful payments 19,747,987.12. Bill status reconciliation: settled 4,225; partial 775; unpaid 704; overpaid 296. Corrected Gold gate expected PASS and same-batch replay expected no new rows. Actual Spark outputs and evidence must be collected on the user's machine before claiming those tests passed. Local Python contract tests passed 7/7; Spark package was not executable in the artifact creation environment.
