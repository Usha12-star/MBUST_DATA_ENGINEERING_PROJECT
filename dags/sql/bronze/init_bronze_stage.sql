-- Create bronze schema and internal stage for CSV uploads (run before PUT and COPY).

USE DATABASE MBUST_USHA_05;

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE STAGE IF NOT EXISTS bronze.radiology_stage
  FILE_FORMAT = (
    TYPE = CSV
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    SKIP_HEADER = 1
    TRIM_SPACE = TRUE
    NULL_IF = ('NULL', 'None', '')
  );
