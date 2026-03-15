-- Silver: stage cases from Bronze with cleaning and consistent types.
-- Replaces silver.cases with current bronze.raw_cases (idempotent full refresh).

USE DATABASE MBUST_USHA_05;

CREATE SCHEMA IF NOT EXISTS silver;

CREATE OR REPLACE TABLE silver.cases AS
SELECT
  TRIM(case_id)::VARCHAR(50) AS case_id,
  arrival_time::TIMESTAMP_NTZ AS arrival_time,
  end_time::TIMESTAMP_NTZ AS end_time,
  TRIM(patient_type)::VARCHAR(20) AS patient_type,
  TRIM(exam_types)::VARCHAR(500) AS exam_types,
  COALESCE(exam_count, 0)::INTEGER AS exam_count,
  TRIM(COALESCE(total_wait_time, ''))::VARCHAR(50) AS total_wait_time,
  TRIM(COALESCE(total_scan_time, ''))::VARCHAR(50) AS total_scan_time,
  TRIM(COALESCE(throughput_time, ''))::VARCHAR(100) AS throughput_time,
  TRIM(COALESCE(week_day_of_arrival, ''))::VARCHAR(20) AS week_day_of_arrival,
  COALESCE(hour_day_of_arrival, 0)::INTEGER AS hour_day_of_arrival,
  _loaded_at AS bronze_loaded_at,
  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS silver_loaded_at
FROM bronze.raw_cases
WHERE TRIM(case_id) != '';
