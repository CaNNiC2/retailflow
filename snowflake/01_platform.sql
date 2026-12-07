-- =====================================================================
-- RetailFlow 01: warehouse, cost controls, database and schemas
-- Run as ACCOUNTADMIN (resource monitors need it). Safe to re-run.
-- =====================================================================
USE ROLE SYSADMIN;

-- X-Small is the smallest (cheapest) size: 1 credit per hour while running.
-- Auto-suspend after 60 s of inactivity and resume on the next query,
-- so the warehouse only burns credits while work is actually running.
CREATE WAREHOUSE IF NOT EXISTS RETAILFLOW_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  STATEMENT_TIMEOUT_IN_SECONDS = 1800   -- kill runaway queries after 30 min
  COMMENT = 'RetailFlow ingestion, dbt and dashboard';

CREATE DATABASE IF NOT EXISTS RETAILFLOW COMMENT = 'RetailFlow retail analytics';

-- Layered architecture: RAW -> STAGING -> INTERMEDIATE -> MARTS, plus OPS for pipeline metadata.
CREATE SCHEMA IF NOT EXISTS RETAILFLOW.RAW          COMMENT = 'Untouched source data loaded by COPY INTO, all VARCHAR';
CREATE SCHEMA IF NOT EXISTS RETAILFLOW.STAGING      COMMENT = 'dbt: cleaned and typed 1:1 source models';
CREATE SCHEMA IF NOT EXISTS RETAILFLOW.INTERMEDIATE COMMENT = 'dbt: deduplication, validation, quarantine';
CREATE SCHEMA IF NOT EXISTS RETAILFLOW.MARTS        COMMENT = 'dbt: star schema and analytics marts';
CREATE SCHEMA IF NOT EXISTS RETAILFLOW.SNAPSHOTS    COMMENT = 'dbt snapshots: observed history, never rebuilt';
CREATE SCHEMA IF NOT EXISTS RETAILFLOW.OPS          COMMENT = 'Ingestion runs, file ledger, dbt results';

-- Cost guardrail: notify at 75 %, stop new queries at 90 %, kill running ones at 100 %.
-- 5 credits per month is plenty for this project on an X-Small warehouse.
USE ROLE ACCOUNTADMIN;
CREATE RESOURCE MONITOR IF NOT EXISTS RETAILFLOW_RM
  WITH CREDIT_QUOTA = 5
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS
    ON 75 PERCENT DO NOTIFY
    ON 90 PERCENT DO SUSPEND
    ON 100 PERCENT DO SUSPEND_IMMEDIATE;

ALTER WAREHOUSE RETAILFLOW_WH SET RESOURCE_MONITOR = RETAILFLOW_RM;
