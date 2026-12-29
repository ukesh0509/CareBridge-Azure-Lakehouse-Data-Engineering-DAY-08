-- ============================================================================
-- CareBridge Member 4 (Mission D): Azure Databricks Delta Lake MERGE Blueprint
-- NOTE: Reference cloud SQL for production Databricks Delta Lake deployment.
-- Local execution uses src/delta_merge.py (_delta_log + versioned Parquet).
-- ============================================================================

CREATE OR REPLACE TEMP VIEW stg_cdc_patients_dedup AS
WITH ranked AS (
    SELECT
        entity,
        business_key AS patient_id,
        operation,
        CAST(source_sequence AS BIGINT) AS source_sequence,
        CAST(event_timestamp AS TIMESTAMP) AS event_timestamp,
        payload.full_name,
        payload.date_of_birth,
        payload.city,
        payload.registration_date,
        payload.source_system,
        payload.delete_reason,
        ROW_NUMBER() OVER (PARTITION BY business_key, source_sequence ORDER BY event_timestamp ASC) AS rn
    FROM bronze_cdc_changes
    WHERE entity = 'patients'
      AND business_key RLIKE '^PAT-[0-9]{5}$'
      AND event_timestamp IS NOT NULL
)
SELECT
    *,
    sha2(concat_ws('|', coalesce(full_name,''), coalesce(date_of_birth,''), coalesce(city,''),
                   CASE WHEN operation = 'DELETE' THEN '1' ELSE '0' END), 256) AS attr_hash
FROM ranked
WHERE rn = 1;

CREATE OR REPLACE TEMP VIEW stg_cdc_patients_delta AS
SELECT
    s.*,
    cur.patient_id AS existing_key,
    COALESCE(cur.version_num, 0) + 1 AS next_version_num,
    COALESCE(s.full_name, cur.full_name) AS resolved_full_name,
    COALESCE(s.date_of_birth, cur.date_of_birth) AS resolved_dob,
    COALESCE(s.city, cur.city) AS resolved_city,
    COALESCE(s.registration_date, cur.registration_date) AS resolved_reg_date,
    COALESCE(s.source_system, cur.source_system) AS resolved_source_system,
    CASE WHEN s.operation = 'DELETE' THEN 1 ELSE 0 END AS incoming_is_deleted
FROM stg_cdc_patients_dedup s
LEFT JOIN gold.dim_patients_scd2 cur
    ON s.patient_id = cur.patient_id AND cur.current_flag = 'Y'
WHERE (cur.patient_id IS NULL AND s.operation <> 'DELETE')
   OR (
       s.source_sequence > cur.last_source_sequence
       AND (
           (s.operation = 'DELETE' AND cur.is_deleted = 0)
           OR (s.operation IN ('INSERT', 'UPDATE') AND s.attr_hash <> cur.attr_hash)
       )
   );

MERGE INTO gold.dim_patients_scd2 AS tgt
USING stg_cdc_patients_delta AS src
ON tgt.patient_id = src.patient_id AND tgt.current_flag = 'Y'
WHEN MATCHED AND src.existing_key IS NOT NULL THEN
  UPDATE SET tgt.effective_to = src.event_timestamp, tgt.current_flag = 'N';

INSERT INTO gold.dim_patients_scd2 (
    patient_id, full_name, date_of_birth, city, registration_date, source_system,
    version_num, effective_from, effective_to, current_flag,
    is_deleted, delete_reason, attr_hash, last_source_sequence, last_change_event
)
SELECT
    patient_id, resolved_full_name, resolved_dob, resolved_city,
    resolved_reg_date, resolved_source_system,
    next_version_num, event_timestamp, TIMESTAMP '9999-12-31 23:59:59', 'Y',
    incoming_is_deleted, delete_reason, attr_hash, source_sequence,
    CONCAT('DELTA_MERGE_', operation)
FROM stg_cdc_patients_delta;
