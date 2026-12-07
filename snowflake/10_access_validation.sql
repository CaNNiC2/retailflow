-- =====================================================================
-- RetailFlow 10: least-privilege validation
-- NOT YET RUN ON SNOWFLAKE. The automated version of these checks is
-- tests/snowflake/test_snowflake_live.py::test_access_matrix (opt-in, needs credentials).
--
-- Part A lists what each role was granted. Part B tries one action per line as each
-- role; lines marked DENIED must fail with "does not exist or not authorized" or
-- "Insufficient privileges". Run them one at a time in a worksheet and record the result
-- in docs/snowflake-validation-checklist.md.
-- Edition: all editions. Cost: seconds of X-Small time.
-- =====================================================================

-- Part A: the grants as Snowflake sees them.
USE ROLE SECURITYADMIN;
SHOW GRANTS TO ROLE RETAILFLOW_LOADER;
SHOW GRANTS TO ROLE RETAILFLOW_TRANSFORMER;
SHOW GRANTS TO ROLE RETAILFLOW_ANALYST;
SHOW GRANTS TO ROLE RETAILFLOW_DEVELOPER;
SHOW FUTURE GRANTS IN SCHEMA RETAILFLOW.MARTS;
SHOW GRANTS TO USER RETAILFLOW_SVC;
SHOW GRANTS OF ROLE RETAILFLOW_TRANSFORMER;   -- who holds the role

-- In the SHOW GRANTS TO ROLE output, no RetailFlow role should hold anything with
-- granted_on = ACCOUNT (such as CREATE DATABASE or MANAGE GRANTS), and only the
-- transformer and developer should own tables.

-- The service user must be key-pair only: TYPE = SERVICE and no password.
DESCRIBE USER RETAILFLOW_SVC;   -- check TYPE = SERVICE, HAS_PASSWORD = false, RSA_PUBLIC_KEY_FP set

-- Part B: try each action as each role.
USE WAREHOUSE RETAILFLOW_WH;

-- LOADER: writes RAW and OPS, cannot read or change the dbt layers.
USE ROLE RETAILFLOW_LOADER;
SELECT COUNT(*) FROM RETAILFLOW.RAW.SALES;                          -- ALLOWED
SELECT COUNT(*) FROM RETAILFLOW.OPS.PIPELINE_RUNS;                  -- ALLOWED
LIST @RETAILFLOW.RAW.LANDING_STAGE;                                 -- ALLOWED
-- SELECT COUNT(*) FROM RETAILFLOW.MARTS.FCT_SALES;                 -- DENIED
-- CREATE TABLE RETAILFLOW.MARTS.LOADER_PROBE (x INT);              -- DENIED
-- DELETE FROM RETAILFLOW.RAW.SALES WHERE 1 = 0;                    -- DENIED (append only)

-- TRANSFORMER: reads RAW and OPS, builds the dbt schemas, cannot write RAW or the stage.
USE ROLE RETAILFLOW_TRANSFORMER;
SELECT COUNT(*) FROM RETAILFLOW.RAW.SALES;                          -- ALLOWED
CREATE OR REPLACE TABLE RETAILFLOW.STAGING.TRANSFORMER_PROBE (x INT); -- ALLOWED
DROP TABLE RETAILFLOW.STAGING.TRANSFORMER_PROBE;                    -- ALLOWED (owner)
-- INSERT INTO RETAILFLOW.RAW.STORES (store_id) VALUES ('PROBE');   -- DENIED
-- PUT file:///tmp/x.csv @RETAILFLOW.RAW.LANDING_STAGE;             -- DENIED (from SnowSQL)
-- UPDATE RETAILFLOW.OPS.PIPELINE_RUNS SET status = status;         -- DENIED

-- ANALYST: reads MARTS, OPS and the quarantine table, nothing else, cannot write anywhere.
USE ROLE RETAILFLOW_ANALYST;
SELECT COUNT(*) FROM RETAILFLOW.MARTS.FCT_SALES;                    -- ALLOWED
SELECT COUNT(*) FROM RETAILFLOW.OPS.INGESTION_RUNS;                 -- ALLOWED
SHOW WAREHOUSES LIKE 'RETAILFLOW_WH';                               -- ALLOWED (MONITOR)
-- SELECT COUNT(*) FROM RETAILFLOW.RAW.SALES;                       -- DENIED
SELECT COUNT(*) FROM RETAILFLOW.INTERMEDIATE.QUARANTINE_SALES;     -- ALLOWED (dbt grant)
-- SELECT COUNT(*) FROM RETAILFLOW.INTERMEDIATE.INT_SALES_VALIDATED; -- DENIED
-- CREATE TABLE RETAILFLOW.MARTS.ANALYST_PROBE (x INT);             -- DENIED
-- ALTER WAREHOUSE RETAILFLOW_WH SET WAREHOUSE_SIZE = 'SMALL';      -- DENIED (would also cost more)

-- DEVELOPER (after 08): everything in RETAILFLOW_DEV, nothing in RETAILFLOW.
USE ROLE RETAILFLOW_DEVELOPER;
SELECT COUNT(*) FROM RETAILFLOW_DEV.MARTS.FCT_SALES;                -- ALLOWED
-- SELECT COUNT(*) FROM RETAILFLOW.MARTS.FCT_SALES;                 -- DENIED
