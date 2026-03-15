-- Gold: create dimension tables from Silver (idempotent full refresh).

USE DATABASE MBUST_USHA_05;

CREATE SCHEMA IF NOT EXISTS gold;

-- dim_patient_type: H = Inpatient, S = Outpatient (or Scheduled)
CREATE OR REPLACE TABLE gold.dim_patient_type AS
SELECT patient_type_code, patient_type_name FROM (
  SELECT TRIM(patient_type) AS patient_type_code,
         CASE TRIM(patient_type)
           WHEN 'H' THEN 'Inpatient'
           WHEN 'S' THEN 'Outpatient'
           ELSE TRIM(patient_type)
         END AS patient_type_name
  FROM silver.cases
  WHERE TRIM(COALESCE(patient_type, '')) != ''
  UNION
  SELECT 'H', 'Inpatient'
  UNION
  SELECT 'S', 'Outpatient'
) u
QUALIFY ROW_NUMBER() OVER (PARTITION BY patient_type_code ORDER BY patient_type_name) = 1;

-- dim_modality: distinct modalities from silver.exams and silver.events
CREATE OR REPLACE TABLE gold.dim_modality AS
SELECT
  modality_code,
  modality_name
FROM (
  SELECT TRIM(modality) AS modality_code, TRIM(modality) AS modality_name
  FROM silver.exams WHERE TRIM(COALESCE(modality, '')) != ''
  UNION
  SELECT TRIM(modality), TRIM(modality)
  FROM silver.events WHERE TRIM(COALESCE(modality, '')) != '' AND modality IS NOT NULL
) u
QUALIFY ROW_NUMBER() OVER (PARTITION BY modality_code ORDER BY modality_name) = 1;

-- dim_date: calendar dimension from case/exam dates in silver
CREATE OR REPLACE TABLE gold.dim_date AS
SELECT
  to_varchar(dt, 'YYYYMMDD')::INTEGER AS date_key,
  dt::DATE AS date_value,
  DAYOFWEEK(dt) AS day_of_week,
  DAYNAME(dt)::VARCHAR(20) AS day_name,
  MONTH(dt) AS month_num,
  YEAR(dt) AS year_num
FROM (
  SELECT DISTINCT arrival_time::DATE AS dt FROM silver.cases
  UNION
  SELECT DISTINCT start_exam::DATE FROM silver.exams
) d
ORDER BY date_key;

-- dim_scenario: distinct scenario_id from silver.events
CREATE OR REPLACE TABLE gold.dim_scenario AS
SELECT
  TRIM(scenario_id)::VARCHAR(200) AS scenario_id,
  TRIM(scenario_id)::VARCHAR(200) AS scenario_name
FROM silver.events
WHERE TRIM(COALESCE(scenario_id, '')) != ''
QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(scenario_id) ORDER BY scenario_id) = 1;
