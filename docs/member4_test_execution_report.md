# CareBridge Member 4 — Test Execution Report (Mission D)

**Command Executed:** `python -m pytest tests/test_cdc.py tests/test_scd_type2.py tests/test_member1.py -v`  
**Verbatim Log:** [`evidence/05_pytest_results.log`](../evidence/05_pytest_results.log)  
**Result:** **`16 passed in 11.85s` (EXIT_CODE: 0)**  

---

## 1. Scenario-to-Test Coverage Matrix (All 14 Required Scenarios + Member 1 Regression)

| # | Required Scenario | Test Function | Result | Verified Assertion Evidence |
| :-: | :--- | :--- | :---: | :--- |
| 1 | New INSERT event | `tests/test_cdc.py::test_new_insert_event` | **PASSED** | `PAT-09001` inserted `v1`, `city='Bengaluru'`, `current_flag='Y'` |
| 2 | Existing record UPDATE | `tests/test_cdc.py::test_existing_record_update` | **PASSED** | `PAT-09002`: `v1` closed (`effective_to='2026-06-15 11:00:00'`, `current_flag='N'`), `v2` `Mumbai` active |
| 3 | DELETE operation | `tests/test_cdc.py::test_delete_soft_tombstone_preserves_history` | **PASSED** | `PAT-00031..00035` soft-deleted (`is_deleted=1`, `delete_reason='synthetic_erasure_request'`), prior row preserved |
| 4 | Duplicate CDC delivery | `tests/test_cdc.py::test_duplicate_delivery_and_idempotent_replay_via_delta_merge` | **PASSED** | Actual `PAT-00006 seq=1026` duplicate yields `SKIPPED_DUPLICATE_EVENT: 1` |
| 5 | Replaying same event twice | `tests/test_cdc.py::test_duplicate_delivery_and_idempotent_replay_via_delta_merge` | **PASSED** | Reloaded `ChangeTracker` ledger catches `60/60` replayed events; `0` new rows; Delta v0 vs v1 snapshots match |
| 6 | Older `source_sequence` after newer | `tests/test_cdc.py::test_out_of_order_stale_sequence_rejected` | **PASSED** | `PAT-00007` retains `Ahmedabad` (`seq=1027`); `LegacyCity` (`seq=977`) rejected & absent from history |
| 7 | Multiple updates same key | `tests/test_cdc.py::test_multiple_updates_same_business_key` | **PASSED** | `PAT-00012`: `Mumbai→Kolkata→Bhubaneswar`; `PAT-00019`: `Hyderabad→Pune→Chennai` |
| 8 | SCD2 historical version creation | `tests/test_scd_type2.py::test_scd2_version_creation_and_effective_windows` | **PASSED** | Contiguous windows, `OPEN_EFFECTIVE_TO='9999-12-31 23:59:59'`, `CLN-001` Hub rename & `CLN-012` inactive |
| 9 | One current record per key | `tests/test_scd_type2.py::test_exactly_one_current_record_and_valid_ranges` | **PASSED** | `5,139` patient rows / `5,020` keys (`0` dup current, `0` invalid ranges, `0` overlaps, `0` gaps); `15` clinic rows / `12` keys / `11` `active_flag='Y'` |
| 10 | Reprocessing unchanged record | `tests/test_scd_type2.py::test_unchanged_record_creates_no_spurious_version` | **PASSED** | `PAT-00021`, `PAT-00022`, `PAT-00029` remain single `v1` rows; `SKIPPED_NO_CHANGE == 3` |
| 11 | Late billing correction | `tests/test_cdc.py::test_late_billing_corrections_no_double_count` | **PASSED** | `150` real late adjustments (`-104,437.69`), `5` quarantined, `103` flipped to `OVERPAID`, `155` report rows |
| 12 | Prevent double-counted revenue | `tests/test_cdc.py::test_late_billing_corrections_no_double_count` | **PASSED** | Valid net `23,895,500.93` vs naive double-count `24,552,008.67` (`656,507.74` prevented); unit `900→750` = `750.00` (NOT `1,650.00`) |
| 13 | Invalid business key | `tests/test_cdc.py::test_invalid_business_key_rejected` | **PASSED** | Empty key, `BAD-KEY`, and payload mismatch `PAT-00001 != PAT-00099` → `3` rejected, `0` rows written |
| 14 | Missing/invalid event timestamp | `tests/test_cdc.py::test_missing_or_invalid_timestamp_rejected` | **PASSED** | Empty `""` and `"not-a-timestamp"` → `2` rejected, `0` rows written |
| R1 | Member 1 datasets scale | `tests/test_member1.py::TestSyntheticDatasets::test_all_seven_files_exist_and_meet_scale` | **PASSED** | All 7 source files untouched & verified |
| R2 | Member 1 ADLS Gen2 simulation | `tests/test_member1.py::TestADLSGen2Storage::test_zones_landing_and_checksum` | **PASSED** | Zones & SHA-256 intact |
| R3 | Member 1 RBAC & PII masking | `tests/test_member1.py::TestSecurityGovernance::test_rbac_and_pii_masking` | **PASSED** | Denied raw read & masked PII intact |

---

## 2. Historical SQL Execution Summary (`sql/historical_lookup.sql`)

All **10 queries** (`Q1`, `Q2`, `Q3`, `Q3b`, `Q4`, `Q5`, `Q6`, `Q7`, `Q8`, `Q9`) executed cleanly against DuckDB `carebridge_member4_cdc.duckdb`. Verbatim table outputs saved in [`evidence/03_scd_history_and_sql.log`](../evidence/03_scd_history_and_sql.log).

- `Q4` duplicate current records: **`0` rows**
- `Q5` range validation: **`invalid_ranges=0, overlapping_windows=0, gap_windows=0`**
- `Q6` uniqueness check: **`5,020 / 5,020` valid (`violation_count=0`)**
- `Q7` soft-delete lineage: **`21` retained appointments, `14` retained visits** across `PAT-00031..00035`
