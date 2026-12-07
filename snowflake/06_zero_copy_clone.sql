-- =====================================================================
-- RetailFlow 06: zero-copy clone demo
-- NOT YET RUN ON SNOWFLAKE. Written from Snowflake's documented behaviour;
-- see docs/snowflake-validation-checklist.md for what to verify and record.
--
-- Run as SYSADMIN after the pipeline has loaded data at least once.
-- Edition: all editions. Cost: cloning is a metadata operation, so it needs no
-- warehouse and stores no new data until the clone and its source diverge.
-- Only the micro-partitions that change afterwards are billed as new storage.
-- =====================================================================
USE ROLE SYSADMIN;
USE WAREHOUSE RETAILFLOW_WH;

-- 1. Clone one table. The clone shares the source's micro-partitions.
CREATE OR REPLACE TABLE RETAILFLOW.MARTS.FCT_SALES_CLONE_DEMO CLONE RETAILFLOW.MARTS.FCT_SALES;

-- Same row count and same revenue as the source, straight away.
SELECT 'source' AS copy, COUNT(*) AS row_count, SUM(net_revenue) AS net_revenue FROM RETAILFLOW.MARTS.FCT_SALES
UNION ALL
SELECT 'clone', COUNT(*), SUM(net_revenue) FROM RETAILFLOW.MARTS.FCT_SALES_CLONE_DEMO;

-- 2. The clone is independent: a change to it leaves the source alone.
DELETE FROM RETAILFLOW.MARTS.FCT_SALES_CLONE_DEMO WHERE date_day < '2025-11-01';

SELECT 'source' AS copy, COUNT(*) AS row_count FROM RETAILFLOW.MARTS.FCT_SALES
UNION ALL
SELECT 'clone', COUNT(*) FROM RETAILFLOW.MARTS.FCT_SALES_CLONE_DEMO;

-- 3. Storage: ACTIVE_BYTES of the clone covers only the partitions it rewrote.
--    TABLE_STORAGE_METRICS lags by up to a couple of hours, so check it later.
--    CLONE_GROUP_ID is the same for a table and its clones.
SELECT table_schema, table_name, clone_group_id, active_bytes, time_travel_bytes, retained_for_clone_bytes
FROM RETAILFLOW.INFORMATION_SCHEMA.TABLE_STORAGE_METRICS
WHERE table_name IN ('FCT_SALES', 'FCT_SALES_CLONE_DEMO');

-- 4. Clone a table as it was before a statement (combines cloning with Time Travel).
--    Replace the placeholder with a query id from QUERY_HISTORY, for example the DELETE above.
-- CREATE OR REPLACE TABLE RETAILFLOW.MARTS.FCT_SALES_BEFORE_DELETE
--   CLONE RETAILFLOW.MARTS.FCT_SALES_CLONE_DEMO BEFORE (STATEMENT => '<query_id>');

-- 5. A whole-database clone is how 08_dev_prod_isolation.sql builds the dev copy.
--    Things to know before relying on it:
--      * Grants on the cloned database itself are not copied. Grants on the tables and
--        schemas inside it are, so revoke or transfer them (08 does this).
--      * The clone starts with no Time Travel history of its own.
--      * COPY INTO load history belongs to the source table. A cloned table may load
--        files again that the source already loaded, so a dev pipeline should use its
--        own stage and the OPS.INGESTION_FILES ledger, not COPY's load metadata.
--      * Check whether the internal stage RAW.LANDING_STAGE was cloned; 08 creates it
--        if it is missing.

-- Clean up the demo table.
DROP TABLE IF EXISTS RETAILFLOW.MARTS.FCT_SALES_CLONE_DEMO;
