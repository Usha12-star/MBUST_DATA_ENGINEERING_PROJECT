-- Gold: daily summary report table (aggregates by date, modality, patient type).
-- Idempotent: replaces report with current state from fact_exam.

USE DATABASE MBUST_USHA_05;

CREATE SCHEMA IF NOT EXISTS gold;

CREATE OR REPLACE TABLE gold.daily_summary_report AS
SELECT
  f.date_key,
  d.date_value AS report_date,
  d.day_name,
  f.modality_code,
  f.patient_type_code,
  COUNT(DISTINCT f.case_id) AS case_count,
  COUNT(DISTINCT f.exam_id) AS exam_count,
  SUM(f.exam_duration_mins) AS total_exam_minutes,
  ROUND(AVG(f.exam_duration_mins), 2) AS avg_exam_minutes,
  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS report_generated_at
FROM gold.fact_exam f
LEFT JOIN gold.dim_date d ON f.date_key = d.date_key
GROUP BY f.date_key, d.date_value, d.day_name, f.modality_code, f.patient_type_code
ORDER BY f.date_key, f.modality_code, f.patient_type_code;
