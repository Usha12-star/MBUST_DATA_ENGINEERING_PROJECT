-- Bronze: load raw events from data/raw/data/events.csv
-- Expects events.csv to be in internal stage bronze.radiology_stage (upload via Snowflake PUT or Airflow task).

USE DATABASE MBUST_USHA_05;

CREATE TABLE IF NOT EXISTS bronze.raw_events (
  case_id VARCHAR(50),
  exam_id VARCHAR(50),
  activity VARCHAR(200),
  timestamp_start TIMESTAMP_NTZ,
  timestamp_end TIMESTAMP_NTZ,
  total_duration VARCHAR(50),
  modality VARCHAR(50),
  patient_type VARCHAR(20),
  scenario_id VARCHAR(200),
  _loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO bronze.raw_events (
  case_id,
  exam_id,
  activity,
  timestamp_start,
  timestamp_end,
  total_duration,
  modality,
  patient_type,
  scenario_id
)
FROM @bronze.radiology_stage
FILES = ('events.csv')
FILE_FORMAT = (
  TYPE = CSV
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  SKIP_HEADER = 1
  TRIM_SPACE = TRUE
  NULL_IF = ('NULL', 'None', '')
)
ON_ERROR = CONTINUE;
