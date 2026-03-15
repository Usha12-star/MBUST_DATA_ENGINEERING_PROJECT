-- Bronze: load raw exams from data/raw/data/exams.csv
-- Expects exams.csv to be in internal stage bronze.radiology_stage (upload via Snowflake PUT or Airflow task).

USE DATABASE MBUST_USHA_05;

CREATE TABLE IF NOT EXISTS bronze.raw_exams (
  case_id VARCHAR(50),
  exam_id VARCHAR(50),
  modality VARCHAR(50),
  start_exam TIMESTAMP_NTZ,
  end_exam TIMESTAMP_NTZ,
  wait_before_exam VARCHAR(50),
  scan_time_duration VARCHAR(50),
  total_exam_duration VARCHAR(50),
  _loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO bronze.raw_exams (
  case_id,
  exam_id,
  modality,
  start_exam,
  end_exam,
  wait_before_exam,
  scan_time_duration,
  total_exam_duration
)
FROM @bronze.radiology_stage
FILES = ('exams.csv')
FILE_FORMAT = (
  TYPE = CSV
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  SKIP_HEADER = 1
  TRIM_SPACE = TRUE
  NULL_IF = ('NULL', 'None', '')
)
ON_ERROR = CONTINUE;
