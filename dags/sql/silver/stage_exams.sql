-- Silver: stage exams from Bronze with cleaning and consistent types.
-- Replaces silver.exams with current bronze.raw_exams (idempotent full refresh).

USE DATABASE MBUST_USHA_05;

CREATE SCHEMA IF NOT EXISTS silver;

CREATE OR REPLACE TABLE silver.exams AS
SELECT
  TRIM(case_id)::VARCHAR(50) AS case_id,
  TRIM(exam_id)::VARCHAR(50) AS exam_id,
  TRIM(COALESCE(modality, ''))::VARCHAR(50) AS modality,
  start_exam::TIMESTAMP_NTZ AS start_exam,
  end_exam::TIMESTAMP_NTZ AS end_exam,
  TRIM(COALESCE(wait_before_exam, ''))::VARCHAR(50) AS wait_before_exam,
  TRIM(COALESCE(scan_time_duration, ''))::VARCHAR(50) AS scan_time_duration,
  TRIM(COALESCE(total_exam_duration, ''))::VARCHAR(50) AS total_exam_duration,
  _loaded_at AS bronze_loaded_at,
  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS silver_loaded_at
FROM bronze.raw_exams
WHERE TRIM(case_id) != '' AND TRIM(exam_id) != '';
