-- Gold: fact table at exam grain (one row per exam with dimension keys and measures).

USE DATABASE MBUST_USHA_05;

CREATE SCHEMA IF NOT EXISTS gold;

CREATE OR REPLACE TABLE gold.fact_exam AS
SELECT
  e.exam_id,
  e.case_id,
  to_varchar(e.start_exam::DATE, 'YYYYMMDD')::INTEGER AS date_key,
  e.modality AS modality_code,
  c.patient_type AS patient_type_code,
  COALESCE(ev.scenario_id, '')::VARCHAR(200) AS scenario_id,
  e.start_exam,
  e.end_exam,
  DATEDIFF('minute', e.start_exam, e.end_exam) AS exam_duration_mins,
  e.scan_time_duration,
  e.wait_before_exam,
  e.total_exam_duration,
  c.arrival_time AS case_arrival_time,
  c.week_day_of_arrival,
  c.hour_day_of_arrival,
  CURRENT_TIMESTAMP()::TIMESTAMP_NTZ AS gold_loaded_at
FROM silver.exams e
INNER JOIN silver.cases c ON e.case_id = c.case_id
LEFT JOIN (
  SELECT case_id, MAX(scenario_id) AS scenario_id
  FROM silver.events
  WHERE TRIM(COALESCE(scenario_id, '')) != ''
  GROUP BY case_id
) ev ON e.case_id = ev.case_id;
