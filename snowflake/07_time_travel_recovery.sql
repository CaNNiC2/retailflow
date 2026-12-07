-- =====================================================================
-- RetailFlow 07: Time Travel recovery drill
-- NOT YET RUN ON SNOWFLAKE. Written from Snowflake's documented behaviour;
-- see docs/snowflake-validation-checklist.md for what to verify and record.
--
-- Run as SYSADMIN, on a scratch copy so production tables are never touched.
-- Edition: Standard allows at most 1 day of Time Travel; Enterprise and above
-- allow up to 90 days on permanent tables. Transient and temporary tables get
-- at most 1 day and no Fail-safe. Fail-safe (7 days after Time Travel ends) is
-- recoverable only by Snowflake support, not by SQL.
-- Cost: longer retention keeps changed micro-partitions longer and bills them as storage.
-- =====================================================================
USE ROLE SYSADMIN;
USE WAREHOUSE RETAILFLOW_WH;
USE SCHEMA RETAILFLOW.MARTS;

-- Work on a zero-copy clone, not on the real fact table.
CREATE OR REPLACE TABLE TT_DRILL_SALES CLONE FCT_SALES;

-- 1. Retention in force for this table (inherited from schema, database or account).
SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN TABLE TT_DRILL_SALES;

-- Optional edition check: on Standard edition this fails with an error about the
-- maximum retention, on Enterprise it succeeds. Record which one you saw.
-- ALTER TABLE TT_DRILL_SALES SET DATA_RETENTION_TIME_IN_DAYS = 2;

-- Wait about a minute before the next step so the "before" state is clearly in the past.

-- 2. Simulate an operator error: a DELETE without the intended filter.
SET rows_before = (SELECT COUNT(*) FROM TT_DRILL_SALES);
DELETE FROM TT_DRILL_SALES;
SET bad_query_id = LAST_QUERY_ID();
SELECT $rows_before AS rows_before, (SELECT COUNT(*) FROM TT_DRILL_SALES) AS rows_after;

-- 3. Look at the table as it was just before the bad statement.
SELECT COUNT(*) AS rows_before_delete FROM TT_DRILL_SALES BEFORE (STATEMENT => $bad_query_id);

-- 4a. Recover in place: insert the missing rows back from the historical version.
INSERT INTO TT_DRILL_SALES
SELECT * FROM TT_DRILL_SALES BEFORE (STATEMENT => $bad_query_id);

-- 4b. Or recover side by side, which is safer when other writes happened since:
-- CREATE TABLE TT_DRILL_SALES_RESTORED CLONE TT_DRILL_SALES BEFORE (STATEMENT => $bad_query_id);
-- then compare and swap with ALTER TABLE ... SWAP WITH ...

SELECT $rows_before AS rows_before, COUNT(*) AS rows_after_recovery FROM TT_DRILL_SALES;

-- 5. Recover a dropped table.
DROP TABLE TT_DRILL_SALES;
SHOW TABLES HISTORY LIKE 'TT_DRILL_SALES' IN SCHEMA RETAILFLOW.MARTS;   -- dropped_on is set
UNDROP TABLE TT_DRILL_SALES;
SELECT COUNT(*) AS rows_after_undrop FROM TT_DRILL_SALES;

-- 6. Point-in-time query by offset (seconds) or timestamp, for audits:
-- SELECT COUNT(*) FROM FCT_SALES AT (OFFSET => -60 * 30);
-- SELECT COUNT(*) FROM FCT_SALES AT (TIMESTAMP => '2025-12-07 08:00:00'::TIMESTAMP_LTZ);

-- How this fits the pipeline: dbt rebuilds most models, so a bad dbt run is usually
-- fixed by rerunning dbt. Time Travel matters for the tables dbt does NOT rebuild:
-- RAW (the source of truth), OPS (the run and file ledger), the incremental FCT_SALES
-- and the SNAPSHOTS schema, whose history cannot be recreated from source.

DROP TABLE IF EXISTS TT_DRILL_SALES;
