-- Silver: stage events from Bronze with cleaning and consistent types.
-- Replaces silver.events with current bronze.raw_events (idempotent full refresh).

USE DATABASE MBUST_USHA_05;

CREATE SCHEMA IF NOT EXISTS silver;

CREATE OR REPLACE TABLE silver.events AS
SELECT
  TRIM(case_id)::VARCHAR(50) AS case_id,
  NULLIF(TRIM(exam_id), '')::VARCHAR(50) AS exam_id,
  TRIM(activity)::VARCHAR(200) AS activity,
  timestamp_start::TIMESTAMP_NTZ AS timestamp_start,
  timestamp_end::TIMESTAMP_NTZ AS timestamp_end,
  TRIM(COALESCE(total_duration, ''))::VARCHAR(50) AS total_duration,
  NULLIF(TRIM(COALESCE(modality, '')), 'None')::VARCHAR(50) AS modality,
  TRIM(COALESCE(patient_type, ''))::VARCHAR(20) AS patient_type,
  TRIM(COALESCE(scenario_id, ''))::VARCHAR(200) AS scenario_id,
  _loaded_at AS bronze_loaded_at,
  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS silver_loaded_at
FROM bronze.raw_events
WHERE TRIM(case_id) != '';
