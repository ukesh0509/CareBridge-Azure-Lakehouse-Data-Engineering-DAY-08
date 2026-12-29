-- ============================================================================
-- CareBridge Member 4 (Mission D): Historical Lookup & SCD Type 2 Validation SQL
-- Engine: DuckDB (ANSI SQL compatible)
-- Database: data/lakehouse/curated/gold/carebridge_member4_cdc.duckdb
-- ============================================================================

-- Q1: Retrieve current dimension records (active patients vs tombstones + clinics)
SELECT
    'dim_patients_scd2' AS dimension,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT patient_id) AS distinct_keys,
    SUM(CASE WHEN current_flag = 'Y' THEN 1 ELSE 0 END) AS current_incl_deleted,
    SUM(CASE WHEN current_flag = 'Y' AND is_deleted = 0 THEN 1 ELSE 0 END) AS current_active,
    SUM(CASE WHEN current_flag = 'Y' AND is_deleted = 1 THEN 1 ELSE 0 END) AS soft_deleted_tombstones,
    SUM(CASE WHEN current_flag = 'N' THEN 1 ELSE 0 END) AS historical_closed_versions
FROM dim_patients_scd2
UNION ALL
SELECT
    'dim_clinics_scd2' AS dimension,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT clinic_id) AS distinct_keys,
    SUM(CASE WHEN current_flag = 'Y' THEN 1 ELSE 0 END) AS current_incl_deleted,
    SUM(CASE WHEN current_flag = 'Y' AND active_flag = 'Y' THEN 1 ELSE 0 END) AS current_active,
    SUM(CASE WHEN current_flag = 'Y' AND active_flag = 'N' THEN 1 ELSE 0 END) AS inactive_clinics,
    SUM(CASE WHEN current_flag = 'N' THEN 1 ELSE 0 END) AS historical_closed_versions
FROM dim_clinics_scd2;

-- Q2: Retrieve dimension record valid on a selected past date (AS OF lookup)
WITH probe_dates AS (
    SELECT 'Mid-Raw (2023-02-14)' AS snapshot_label, TIMESTAMP '2023-02-14 00:00:00' AS as_of_ts
    UNION ALL SELECT 'Post-Raw-Update (2023-03-01)', TIMESTAMP '2023-03-01 00:00:00'
    UNION ALL SELECT 'Pre-CDC (2026-06-01)', TIMESTAMP '2026-06-01 00:00:00'
    UNION ALL SELECT 'Post-CDC (2026-06-16)', TIMESTAMP '2026-06-16 00:00:00'
)
SELECT
    p.snapshot_label,
    d.patient_id,
    d.full_name AS masked_name,
    d.date_of_birth AS masked_dob,
    d.city,
    d.version_num,
    d.is_deleted,
    d.effective_from,
    d.effective_to
FROM probe_dates p
LEFT JOIN dim_patients_scd2 d
    ON d.patient_id = 'PAT-00012'
   AND p.as_of_ts >= CAST(d.effective_from AS TIMESTAMP)
   AND p.as_of_ts <  CAST(d.effective_to   AS TIMESTAMP)
ORDER BY p.as_of_ts;

-- Q3: Display complete version history for key CDC / SCD2 business keys
SELECT
    patient_sk,
    patient_id,
    full_name AS masked_name,
    city,
    source_system,
    version_num,
    effective_from,
    effective_to,
    current_flag,
    is_deleted,
    last_source_sequence,
    last_change_event
FROM dim_patients_scd2
WHERE patient_id IN ('PAT-00006', 'PAT-00007', 'PAT-00012', 'PAT-00019', 'PAT-00031')
ORDER BY patient_id, version_num;

-- Q3b: Complete clinic SCD Type 2 history (renamed Hub clinics + inactive CLN-012)
SELECT
    clinic_sk,
    clinic_id,
    clinic_name,
    city,
    region,
    active_flag,
    version_num,
    effective_from,
    effective_to,
    current_flag,
    last_source_sequence
FROM dim_clinics_scd2
WHERE clinic_id IN ('CLN-001', 'CLN-002', 'CLN-003', 'CLN-012')
ORDER BY clinic_id, version_num;

-- Q4: Identify duplicate current records (EXPECTED: 0 rows)
SELECT patient_id, COUNT(*) AS current_count
FROM dim_patients_scd2
WHERE current_flag = 'Y'
GROUP BY patient_id
HAVING COUNT(*) > 1;

-- Q5: Validate effective date ranges (invalid, overlapping, or gap windows; EXPECTED: 0 violations)
WITH invalid_ranges AS (
    SELECT 'INVALID_RANGE' AS issue_type, patient_id AS business_key, CAST(version_num AS VARCHAR) AS detail
    FROM dim_patients_scd2
    WHERE CAST(effective_from AS TIMESTAMP) >= CAST(effective_to AS TIMESTAMP)
),
window_pairs AS (
    SELECT
        a.patient_id,
        a.version_num AS v1,
        b.version_num AS v2,
        CAST(a.effective_to AS TIMESTAMP) AS v1_end,
        CAST(b.effective_from AS TIMESTAMP) AS v2_start
    FROM dim_patients_scd2 a
    JOIN dim_patients_scd2 b
        ON a.patient_id = b.patient_id
       AND b.version_num = a.version_num + 1
),
overlap_issues AS (
    SELECT 'OVERLAP' AS issue_type, patient_id, CONCAT('v', v1, '->v', v2) AS detail
    FROM window_pairs WHERE v1_end > v2_start
),
gap_issues AS (
    SELECT 'GAP' AS issue_type, patient_id, CONCAT('v', v1, '->v', v2) AS detail
    FROM window_pairs WHERE v1_end < v2_start
)
SELECT 'VALIDATION_CHECK' AS check_name,
       (SELECT COUNT(*) FROM invalid_ranges) AS invalid_ranges,
       (SELECT COUNT(*) FROM overlap_issues) AS overlapping_windows,
       (SELECT COUNT(*) FROM gap_issues) AS gap_windows;

-- Q6: Verify exactly one current version per business key (EXPECTED: 0 violations)
WITH per_key AS (
    SELECT
        patient_id,
        SUM(CASE WHEN current_flag = 'Y' THEN 1 ELSE 0 END) AS current_cnt
    FROM dim_patients_scd2
    GROUP BY patient_id
)
SELECT
    COUNT(*) AS total_business_keys,
    SUM(CASE WHEN current_cnt = 1 THEN 1 ELSE 0 END) AS keys_with_exactly_one_current,
    SUM(CASE WHEN current_cnt <> 1 THEN 1 ELSE 0 END) AS violation_count
FROM per_key;

-- Q7: Verify soft-deleted patients keep historical lineage (never hard-deleted)
SELECT
    d.patient_id,
    d.delete_reason,
    d.effective_from AS deleted_at,
    COUNT(DISTINCT a.appointment_id) AS retained_appointments,
    COUNT(DISTINCT v.visit_id) AS retained_visits
FROM dim_patients_scd2 d
LEFT JOIN raw_appointments a ON d.patient_id = a.patient_id
LEFT JOIN raw_visits v ON d.patient_id = v.patient_id
WHERE d.current_flag = 'Y' AND d.is_deleted = 1
GROUP BY d.patient_id, d.delete_reason, d.effective_from
ORDER BY d.patient_id;

-- Q8: CDC Execution Summary by Batch & Processing Status (Primary + Replay)
SELECT batch_id, processing_status, COUNT(*) AS event_count
FROM cdc_execution_report
GROUP BY batch_id, processing_status
ORDER BY batch_id, processing_status;

-- Q9: Billing Correction Reconciliation Summary
SELECT
    correction_status,
    COUNT(*) AS bill_count,
    ROUND(SUM(COALESCE(CAST(original_net_amount AS DOUBLE), 0)), 2) AS orig_net_total,
    ROUND(SUM(COALESCE(CAST(corrected_net_amount AS DOUBLE), 0)), 2) AS corrected_net_total,
    ROUND(SUM(COALESCE(CAST(adjustment_delta AS DOUBLE), 0)), 2) AS net_adjustment_delta,
    SUM(CASE WHEN shifted_to_overpaid = 'Y' THEN 1 ELSE 0 END) AS shifted_to_overpaid_cnt
FROM billing_correction_report
GROUP BY correction_status
ORDER BY correction_status;
