-- =====================================================================
-- RetailFlow 08: dev / prod isolation with a zero-copy clone
-- NOT YET RUN ON SNOWFLAKE. Written from Snowflake's documented behaviour;
-- see docs/snowflake-validation-checklist.md for what to verify and record.
--
-- Design: production lives in RETAILFLOW and is written only by the pipeline roles.
-- Development happens in RETAILFLOW_DEV, a zero-copy clone owned by one role,
-- RETAILFLOW_DEVELOPER, which has no privileges at all on RETAILFLOW. A bad dev
-- model can therefore never overwrite a production table: the grants forbid it,
-- not only the dbt target settings.
--
-- Run as ACCOUNTADMIN (uses SYSADMIN, USERADMIN and SECURITYADMIN). Re-run to refresh dev.
-- Edition: all editions. Cost: the clone is free until it diverges; dev runs use
-- the same X-Small warehouse and its resource monitor.
-- =====================================================================

-- 1. The developer role. It rolls up to SYSADMIN like the other custom roles.
USE ROLE USERADMIN;
CREATE ROLE IF NOT EXISTS RETAILFLOW_DEVELOPER;
USE ROLE SECURITYADMIN;
GRANT ROLE RETAILFLOW_DEVELOPER TO ROLE SYSADMIN;
GRANT USAGE ON WAREHOUSE RETAILFLOW_WH TO ROLE RETAILFLOW_DEVELOPER;

-- 2. Build (or rebuild) dev as a clone of prod. OR REPLACE throws dev away, by design.
USE ROLE SYSADMIN;
CREATE OR REPLACE DATABASE RETAILFLOW_DEV CLONE RETAILFLOW
  COMMENT = 'RetailFlow development copy, zero-copy clone of RETAILFLOW';

-- 3. Hand everything in dev to the developer role and drop the grants the clone
--    copied from prod (child objects keep their prod grants, for example the
--    analyst's SELECT on MARTS tables). REVOKE CURRENT GRANTS removes them.
USE ROLE SECURITYADMIN;
GRANT OWNERSHIP ON DATABASE RETAILFLOW_DEV TO ROLE RETAILFLOW_DEVELOPER REVOKE CURRENT GRANTS;
GRANT OWNERSHIP ON ALL SCHEMAS IN DATABASE RETAILFLOW_DEV TO ROLE RETAILFLOW_DEVELOPER REVOKE CURRENT GRANTS;
GRANT OWNERSHIP ON ALL TABLES  IN DATABASE RETAILFLOW_DEV TO ROLE RETAILFLOW_DEVELOPER REVOKE CURRENT GRANTS;
GRANT OWNERSHIP ON ALL VIEWS   IN DATABASE RETAILFLOW_DEV TO ROLE RETAILFLOW_DEVELOPER REVOKE CURRENT GRANTS;
GRANT OWNERSHIP ON ALL FILE FORMATS IN DATABASE RETAILFLOW_DEV TO ROLE RETAILFLOW_DEVELOPER REVOKE CURRENT GRANTS;
GRANT OWNERSHIP ON ALL STAGES  IN DATABASE RETAILFLOW_DEV TO ROLE RETAILFLOW_DEVELOPER REVOKE CURRENT GRANTS;

-- 4. Dev gets its own landing stage if the clone did not bring one.
USE ROLE RETAILFLOW_DEVELOPER;
USE WAREHOUSE RETAILFLOW_WH;
CREATE STAGE IF NOT EXISTS RETAILFLOW_DEV.RAW.LANDING_STAGE
  FILE_FORMAT = RETAILFLOW_DEV.RAW.CSV_FORMAT
  COMMENT = 'Dev landing stage';

-- 5. Prove the isolation. The first two queries succeed, the last two must fail
--    with "does not exist or not authorized".
SELECT COUNT(*) AS dev_fact_rows FROM RETAILFLOW_DEV.MARTS.FCT_SALES;
CREATE OR REPLACE TABLE RETAILFLOW_DEV.MARTS.ISOLATION_CHECK AS SELECT 1 AS ok;
-- Expected to fail:
-- SELECT COUNT(*) FROM RETAILFLOW.MARTS.FCT_SALES;
-- CREATE TABLE RETAILFLOW.MARTS.ISOLATION_CHECK AS SELECT 1 AS ok;
DROP TABLE RETAILFLOW_DEV.MARTS.ISOLATION_CHECK;

-- 6. Prod roles cannot see dev either (no USAGE on the dev database). Expected to fail:
-- USE ROLE RETAILFLOW_ANALYST;
-- SELECT COUNT(*) FROM RETAILFLOW_DEV.MARTS.FCT_SALES;

-- 7. Point a human at dev (never the service user):
-- USE ROLE SECURITYADMIN;
-- GRANT ROLE RETAILFLOW_DEVELOPER TO USER <your_user>;
--
-- Then run dbt against dev with the snowflake_dev target in dbt/profiles.yml:
--   SNOWFLAKE_DEV_ROLE=RETAILFLOW_DEVELOPER SNOWFLAKE_DEV_DATABASE=RETAILFLOW_DEV \
--   dbt build --target snowflake_dev
-- and the pipeline with RETAILFLOW_MODE=snowflake, SNOWFLAKE_DATABASE=RETAILFLOW_DEV and
-- SNOWFLAKE_LOADER_ROLE / SNOWFLAKE_TRANSFORMER_ROLE / SNOWFLAKE_ANALYST_ROLE all set
-- to RETAILFLOW_DEVELOPER.
--
-- Promotion to prod is not a copy from dev: the same code is merged to main and the
-- production pipeline rebuilds prod with its own roles.
