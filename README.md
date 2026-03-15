# Radiology ETL Pipeline

### Medallion Architecture · Apache Airflow · Snowflake · Docker

**Student:** `Usha` · **Email:** `usha.lamgade@mbust.edu.np` · **Snowflake DB:** `MBUST_USHA_05` · **Warehouse:** `COMPUTE_WH`

---

## Table of Contents

1. [Project Overview](#-project-overview)
2. [System Architecture](#-system-architecture)
3. [Pipeline DAGs](#-pipeline-dags)
4. [Medallion Layers](#-medallion-layers)
5. [Repository Structure](#-repository-structure)
6. [Setup Guide](#-setup-guide)
7. [Observability & Notes](#-observability--notes)

---

## Project Overview

An end-to-end **Radiology ETL** pipeline implementing the **Medallion Architecture** (Bronze → Silver → Gold) using **Apache Airflow** (Dockerized) for orchestration and **Snowflake** as the cloud data warehouse.

The pipeline ingests radiology **cases**, **events**, and **exams** CSV data, loads them into Bronze, cleans and stages in Silver, and builds a Gold layer with dimensions, fact table, and a daily summary report.

| Layer      | Schema | Description                                                                 |
| ---------- | ------ | --------------------------------------------------------------------------- |
| **Bronze** | BRONZE | Raw ingestion — COPY INTO from staged CSVs; tables: `raw_cases`, `raw_events`, `raw_exams` |
| **Silver** | SILVER | Cleaned, typed staging: `cases`, `events`, `exams` with `_loaded_at` audit  |
| **Gold**   | GOLD   | Star-style model — dimensions, `fact_exam`, and `daily_summary_report`       |

**Data source:** `data/raw/data/` — `cases.csv`, `events.csv`, `exams.csv` (radiology cases, activities, and exam records).

---

## System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     LOCAL MACHINE / DOCKER                      │
│                                                                 │
│   ┌──────────────────┐      ┌──────────────────────────────┐    │
│   │  Radiology CSVs  │─────▶│   Apache Airflow             │   │
│   │  data/raw/data/  │      │   (Docker Compose)           │    │
│   │  cases, events,  │      │                              │    │
│   │  exams           │      │  ┌─────────┐  ┌──────────┐   │    │
│   └──────────────────┘      │  │Scheduler│  │Webserver │   │    │
│                             │  └────┬────┘  │ :8081    │   │    │
│                             └───────┼───────┴──────────┘   │    │
└─────────────────────────────────────┼───────────────────────────┘
                                      │ SnowflakeHook / PUT
                                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                    SNOWFLAKE — MBUST_USHA_05                     │
│                                                                  │
│  ┌─────────────┐    ┌─────────────┐    ┌──────────────────────┐ │
│  │   BRONZE    │───▶│   SILVER    │───▶│        GOLD           │ │
│  │             │    │             │    │                        │ │
│  │ raw_cases   │    │ cases       │    │ dim_patient_type       │ │
│  │ raw_events  │    │ events      │    │ dim_modality           │ │
│  │ raw_exams   │    │ exams       │    │ dim_date, dim_scenario │ │
│  │             │    │             │    │ fact_exam              │ │
│  │ radiology_  │    │             │    │ daily_summary_report   │ │
│  │ stage       │    │             │    │                        │ │
│  └─────────────┘    └─────────────┘    └────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
        │ Email on failure (Gmail SMTP)
        ▼
  usha.lamgade@mbust.edu.np
```

| Component       | Technology                    | Role                                                |
| --------------- | ----------------------------- | --------------------------------------------------- |
| Data source     | Radiology CSVs (cases, events, exams) | Raw data in `data/raw/data/`                 |
| Orchestration   | Apache Airflow 2.9.1 (Docker) | Schedules and runs 3 DAGs with cross-DAG sensors    |
| Connection      | SnowflakeHook                 | Airflow → Snowflake via `snowflake_default`         |
| Bronze          | Internal stage + COPY INTO    | PUT CSVs to stage; load into raw_* tables          |
| Silver          | CREATE OR REPLACE TABLE AS    | Cleaned, typed tables from Bronze                   |
| Gold            | Dimensions + fact + report    | dim_*, fact_exam, daily_summary_report             |
| Failure alert   | Airflow → Gmail SMTP          | Email on task failure                               |

---

## Pipeline DAGs

Three DAGs run in sequence (Silver waits for Bronze, Gold waits for Silver):

```
dag_1_load_bronze
        │
        ├── init_bronze_stage      (CREATE SCHEMA + STAGE)
        ├── upload_raw_to_stage    (PUT cases/events/exams.csv to @bronze.radiology_stage)
        └── bronze_load            (COPY INTO raw_cases, raw_events, raw_exams)
        │
        ▼  ExternalTaskSensor: bronze_load_complete
dag_2_load_silver
        │
        └── silver_stage           (stage_cases, stage_events, stage_exams in parallel)
        │
        ▼  ExternalTaskSensor: silver_load_complete
dag_3_load_gold
        │
        ├── gold_transform         (load_dimensions → load_facts)
        └── reporting              (daily_summary_report → send_success_email)
```

| DAG                  | File          | What it does                                                                 |
| -------------------- | ------------- | ---------------------------------------------------------------------------- |
| dag_1_load_bronze    | dags/dag_1.py | Creates DB/schema/stage, PUTs CSVs to stage, COPY INTO Bronze raw_* tables  |
| dag_2_load_silver    | dags/dag_2.py | Full refresh of Silver: cases, events, exams from Bronze                    |
| dag_3_load_gold      | dags/dag_3.py | Builds Gold dimensions, fact_exam, daily_summary_report; sends success email |

**Idempotency:** Bronze uses COPY INTO; Silver and Gold use `CREATE OR REPLACE TABLE` / full refresh. Re-running produces the same outcome.

---

## Medallion Layers

### Bronze — Raw ingestion

- **Schema:** `MBUST_USHA_05.BRONZE`
- Internal stage `radiology_stage` holds uploaded CSVs; `COPY INTO` loads into:
  - `raw_cases` — case_id, arrival_time, end_time, patient_type, exam_types, exam_count, durations, week_day, hour_day
  - `raw_events` — case_id, exam_id, activity, timestamps, modality, patient_type, scenario_id
  - `raw_exams` — case_id, exam_id, modality, start/end exam, wait/scan/total duration
- Every row has `_loaded_at` (Bronze load timestamp).

### Silver — Cleaned & typed

- **Schema:** `MBUST_USHA_05.SILVER`
- Tables: `cases`, `events`, `exams` — TRIM, COALESCE, type casts; empty/invalid keys filtered.
- Columns include `bronze_loaded_at` and `silver_loaded_at`.

### Gold — Analytics layer

- **Schema:** `MBUST_USHA_05.GOLD`
- **Dimensions:** `dim_patient_type`, `dim_modality`, `dim_date`, `dim_scenario`
- **Fact:** `fact_exam` — one row per exam with date_key, modality_code, patient_type_code, scenario_id, exam_duration_mins, etc.
- **Report:** `daily_summary_report` — aggregates by date, modality, patient type (case_count, exam_count, total/avg exam minutes).

---

## Repository Structure

```
radiology-etl/
├── dags/
│   ├── dag_1.py                    # CSV → Bronze (init, PUT, COPY)
│   ├── dag_2.py                    # Bronze → Silver
│   ├── dag_3.py                    # Silver → Gold + report + email
│   └── sql/
│       ├── bronze/
│       │   ├── init_bronze_stage.sql
│       │   ├── load_raw_cases.sql
│       │   ├── load_raw_events.sql
│       │   └── load_raw_exams.sql
│       ├── silver/
│       │   ├── stage_cases.sql
│       │   ├── stage_events.sql
│       │   └── stage_exams.sql
│       └── gold/
│           ├── load_dimensions.sql
│           ├── load_facts.sql
│           └── daily_summary_report.sql
├── data/
│   └── raw/
│       └── data/
│           ├── cases.csv           # Radiology cases (place here)
│           ├── events.csv          # Events/activities
│           └── exams.csv           # Exam records
├── scripts/
│   └── airflow-init-connections.sh   # Creates snowflake_default from .env
├── logs/                             # Airflow logs (Docker)
├── plugins/                          # Airflow plugins (Docker)
├── docker-compose.yml                # Airflow + Postgres
├── requirements.txt                  # apache-airflow, snowflake provider, etc.
├── .env                              # Secrets — NOT committed
├── .gitignore
└── README.md
```

**SQL path resolution:** The DAGs reference SQL files like `sql/bronze/load_raw_events.sql`. That path is **relative to the DAGs folder** (`dags/`), so the actual file is `dags/sql/bronze/load_raw_events.sql`. Airflow loads it from there when the task runs.

---

## Setup Guide

### Prerequisites

| Tool              | Version / Note        |
| ----------------- | --------------------- |
| Docker Desktop    | v4.0+                 |
| Snowflake account| Free trial or paid    |
| Gmail (2FA)       | For SMTP failure alerts |

### Step 1 — Clone and place data

Ensure `data/raw/data/` contains:

- `cases.csv`
- `events.csv`
- `exams.csv`

### Step 2 — Configure `.env`

Create a `.env` file in the project root. **Do not commit it.**

```env
# Snowflake
SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_USER=your_username
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_DATABASE=MBUST_USHA_05
SNOWFLAKE_WAREHOUSE=COMPUTE_WH

# Gmail (failure alerts)
GMAIL_USER=your_email@gmail.com
GMAIL_APP_PASSWORD=your_16_char_app_password

# Optional
AIRFLOW_UID=501
```

### Step 3 — Start Airflow and run init

```bash
# Start Postgres + Airflow (webserver on port 8081)
docker compose up -d

# One-time: migrate DB, create admin user, create snowflake_default connection
docker compose run --rm airflow-init
```

Login: **http://localhost:8081** with `admin` / `admin`.

**If `snowflake_default` is missing:** Run init again, or:

```bash
docker compose run --rm airflow-webserver bash /opt/airflow/scripts/airflow-init-connections.sh
```

### Step 4 — Verify DAGs

```bash
docker compose run --rm airflow-webserver airflow dags list
docker compose run --rm airflow-webserver airflow dags list-import-errors
```

You should see `dag_1_load_bronze`, `dag_2_load_silver`, `dag_3_load_gold` with no import errors.

### Step 5 — Trigger the pipeline

In the Airflow UI:

1. Unpause and trigger **dag_1_load_bronze**.
2. After it succeeds, trigger **dag_2_load_silver** (it waits for Bronze via sensor).
3. Then trigger **dag_3_load_gold** (it waits for Silver).

Or trigger all three; Gold and Silver will wait for their upstream DAG runs.

### Step 6 — Verify in Snowflake

```sql
USE DATABASE MBUST_USHA_05;

SELECT COUNT(*) FROM bronze.raw_cases;
SELECT COUNT(*) FROM silver.cases;
SELECT COUNT(*) FROM gold.fact_exam;
SELECT * FROM gold.daily_summary_report LIMIT 10;
```

---

## Observability & Notes

### Failure alerts

Configured in DAG `default_args`: email to `usha.lamgade@mbust.edu.np` on **task failure** (Gmail SMTP, port 587).

### Success notification

**dag_3_load_gold** sends an email on success after `daily_summary_report` runs (EmailOperator).

### Notes

- **AIRFLOW_UID:** On Windows with Docker Desktop, if you see permission errors on `logs/` or `plugins/`, try `AIRFLOW_UID=0` in `.env`.
- **FERNET_KEY:** A default is set in `docker-compose.yml` for local use. Override with `AIRFLOW__CORE__FERNET_KEY` in `.env` for production.
- **Database:** All SQL and the upload task use database **MBUST_USHA_05** (from `.env` / connection). The init script creates the DB if it does not exist.

---

**Radiology ETL · Medallion Architecture · Apache Airflow · Snowflake · Docker**

_Capstone Data Engineering — Radiology pipeline_
