# Member 3 testing report — CareBridge Day 08

**Contributor:** Nimmanapalli Ukesh Reddy — 29 December 2026  
**Scope:** Local Spark/Delta batch transformation and quality gate.

| Test | Actual result | Outcome |
|---|---|---|
| Python contract unit tests | 7 passed in package verification environment | PASS |
| Delta Lake compatibility smoke test | User terminal reported count 1 | PASS |
| Bronze/Silver initial ingestion and reconciliation | 44,562 source rows, 43,987 accepted, 25 rejects, 550 superseded | PASS |
| Gold gate on critical errors | BLOCKED, expected failure path | PASS |
| Corrected run | Gold PASS, 43,997 accepted; critical rejects 0 | PASS |
| Idempotent replay | 12 Bronze/Silver + 7 Gold entries REPLAY_VERIFIED, same financial totals | PASS |
| Schema drift | SCHEMA_DRIFT; incompatible renamed column blocked | PASS |
| Controlled evolution | PASS with authorized optional source_note | PASS |
| Performance equivalence | 15,985 matched rows and equal aggregate results | PASS |
| Financial reconciliation | Count and money reconciliation true; net billing 23,918,612.80 | PASS |

## Evidence locations

| Scenario | Directory under reports/member3 |
|---|---|
| Original | original_20261229T092527501753Z |
| Corrected | corrected_20261229T093051469088Z |
| Replay | corrected_20261229T093617851545Z |
| Schema drift | schema_drift_20261229T094349391580Z |
| Evolution | schema_evolution_20261229T094410680398Z |

The 38 exported report files are retained unchanged. Refer to quality_scorecard.csv, gold_gate.json, financial_reconciliation.csv, snapshot_modes.csv and gold_tables.csv for specific assertions. The corrected run also includes the measured performance_comparison.csv and physical plans. The schema drift run provides the gate error JSON. Report-derived PNGs are visual summaries only.

Test scope excludes actual Azure deployment, multi-writer consistency, production patient data and team-wide CDC/analytics verification. Expected blocked cases are passing tests, not successful Gold publications.
