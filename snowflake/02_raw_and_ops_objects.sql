-- =====================================================================
-- RetailFlow 02: file format, internal stage, raw tables, ops tables
-- Run as SYSADMIN after 01. Safe to re-run.
-- Raw columns are VARCHAR on purpose: the raw layer must accept whatever
-- the source sends (e.g. quantity = 'two') so nothing is lost before dbt
-- validates it. Typing and cleaning happen in dbt staging models.
-- =====================================================================
USE ROLE SYSADMIN;
USE WAREHOUSE RETAILFLOW_WH;
USE DATABASE RETAILFLOW;

CREATE FILE FORMAT IF NOT EXISTS RAW.CSV_FORMAT
  TYPE = CSV
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  EMPTY_FIELD_AS_NULL = TRUE
  NULL_IF = ('')
  TRIM_SPACE = FALSE                      -- keep raw values exactly as delivered
  ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE
  ENCODING = 'UTF8';

-- Named internal stage: files are PUT here, then bulk-loaded with COPY INTO.
CREATE STAGE IF NOT EXISTS RAW.LANDING_STAGE
  FILE_FORMAT = RAW.CSV_FORMAT
  COMMENT = 'Landing area for source CSV files';

CREATE TABLE IF NOT EXISTS RAW.STORES (
  store_id VARCHAR, store_name VARCHAR, city VARCHAR, region VARCHAR,
  opened_date VARCHAR, store_size_sqm VARCHAR,
  _batch_id VARCHAR, _source_file VARCHAR, _source_row NUMBER, _loaded_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS RAW.PRODUCTS (
  product_id VARCHAR, product_name VARCHAR, category VARCHAR, brand VARCHAR,
  unit_price VARCHAR, unit_cost VARCHAR,
  _batch_id VARCHAR, _source_file VARCHAR, _source_row NUMBER, _loaded_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS RAW.CUSTOMERS (
  customer_id VARCHAR, first_name VARCHAR, last_name VARCHAR, email VARCHAR,
  city VARCHAR, signup_date VARCHAR, loyalty_tier VARCHAR,
  _batch_id VARCHAR, _source_file VARCHAR, _source_row NUMBER, _loaded_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS RAW.SALES (
  transaction_id VARCHAR, transaction_ts VARCHAR, store_id VARCHAR, customer_id VARCHAR,
  product_id VARCHAR, quantity VARCHAR, unit_price VARCHAR, discount_pct VARCHAR,
  payment_method VARCHAR,
  _batch_id VARCHAR, _source_file VARCHAR, _source_row NUMBER, _loaded_at TIMESTAMP_NTZ
);

-- One row per ingestion run (success, partial or failure).
CREATE TABLE IF NOT EXISTS OPS.INGESTION_RUNS (
  run_id VARCHAR NOT NULL,
  mode VARCHAR,
  started_at TIMESTAMP_NTZ,
  finished_at TIMESTAMP_NTZ,
  status VARCHAR,            -- RUNNING | SUCCESS | PARTIAL | FAILED
  files_seen NUMBER,
  files_loaded NUMBER,
  files_skipped NUMBER,
  files_failed NUMBER,
  rows_loaded NUMBER,
  error_message VARCHAR
);

-- File ledger keyed by content checksum: prevents loading the same file twice,
-- even if it is re-delivered under another name. Upserted with MERGE.
CREATE TABLE IF NOT EXISTS OPS.INGESTION_FILES (
  checksum VARCHAR NOT NULL,  -- SHA-256 of the file content
  file_name VARCHAR,
  entity VARCHAR,
  run_id VARCHAR,
  batch_id VARCHAR,
  status VARCHAR,             -- LOADED | REJECTED | FAILED
  rows_in_file NUMBER,
  rows_loaded NUMBER,
  attempts NUMBER,
  error_message VARCHAR,
  updated_at TIMESTAMP_NTZ
);

-- dbt run/test results, parsed from target/run_results.json after each dbt build.
CREATE TABLE IF NOT EXISTS OPS.DBT_RUN_RESULTS (
  invocation_id VARCHAR,
  generated_at TIMESTAMP_NTZ,
  node_id VARCHAR,
  resource_type VARCHAR,      -- model | test | seed | snapshot
  node_name VARCHAR,
  status VARCHAR,             -- success | error | pass | fail | warn | skipped
  failures NUMBER,
  execution_time_s FLOAT,
  message VARCHAR
);
