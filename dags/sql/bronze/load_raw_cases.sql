-- Bronze: load raw cases from data/raw/data/cases.csv
-- Stage and schema are created by init_bronze_stage.sql; CSVs are uploaded by the upload_raw_to_stage task.

USE DATABASE MBUST_USHA_05;

CREATE TABLE IF NOT EXISTS bronze.raw_cases (
  case_id VARCHAR(50),
  arrival_time TIMESTAMP_NTZ,
  end_time TIMESTAMP_NTZ,
  patient_type VARCHAR(20),
  exam_types VARCHAR(500),
  exam_count INTEGER,
  total_wait_time VARCHAR(50),
  total_scan_time VARCHAR(50),
  throughput_time VARCHAR(100),
  week_day_of_arrival VARCHAR(20),
  hour_day_of_arrival INTEGER,
  _loaded_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

COPY INTO bronze.raw_cases (
  case_id,
  arrival_time,
  end_time,
  patient_type,
  exam_types,
  exam_count,
  total_wait_time,
  total_scan_time,
  throughput_time,
  week_day_of_arrival,
  hour_day_of_arrival
)
FROM @bronze.radiology_stage
FILES = ('cases.csv')
FILE_FORMAT = (
  TYPE = CSV
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  SKIP_HEADER = 1
  TRIM_SPACE = TRUE
  NULL_IF = ('NULL', 'None', '')
)
ON_ERROR = CONTINUE;
