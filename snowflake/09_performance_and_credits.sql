-- =====================================================================
-- RetailFlow 09: warehouse performance and credit usage
-- NOT YET RUN ON SNOWFLAKE. Written from Snowflake's documented behaviour;
-- see docs/snowflake-validation-checklist.md for what to verify and record.
--
-- Run as RETAILFLOW_ANALYST (MONITOR on the warehouse, SNOWFLAKE.USAGE_VIEWER).
-- Queries 2, 5 and 6 read ACCOUNT_USAGE views that may need another SNOWFLAKE database
-- role (for example GOVERNANCE_VIEWER for QUERY_HISTORY). If the analyst gets
-- "not authorized", run them as ACCOUNTADMIN and record which role was needed.
-- Edition: all editions. ACCOUNT_USAGE views lag (WAREHOUSE_METERING_HISTORY up to
-- about 3 hours, QUERY_ATTRIBUTION_HISTORY up to about 8 hours), so look the day after a run.
-- Cost: reading these views uses the X-Small warehouse for seconds. Nothing here
-- resizes the warehouse; a bigger size bills more credits per second it runs.
-- =====================================================================
USE ROLE RETAILFLOW_ANALYST;
USE WAREHOUSE RETAILFLOW_WH;

-- 1. Which pipeline steps take the time? QUERY_TAG is set by the ingestion code
--    ({"app": "retailflow", "component": ...}) and by dbt (retailflow_dbt).
SELECT
    COALESCE(TRY_PARSE_JSON(query_tag):component::STRING, query_tag) AS component,
    COUNT(*)                                  AS queries,
    ROUND(SUM(total_elapsed_time) / 1000, 1)  AS total_s,
    ROUND(MAX(total_elapsed_time) / 1000, 1)  AS slowest_s,
    ROUND(SUM(queued_overload_time) / 1000, 1) AS queued_s,
    SUM(bytes_scanned)                        AS bytes_scanned
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_WAREHOUSE(
       WAREHOUSE_NAME => 'RETAILFLOW_WH', RESULT_LIMIT => 10000))
WHERE query_tag ILIKE '%retailflow%'
  AND start_time >= DATEADD('day', -1, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY total_s DESC;

-- 2. Pruning: how many micro-partitions each slow query read out of the total.
--    A ratio near 1 on a big table means the filter did not prune (worth a look at
--    clustering only if the table is large; RetailFlow's tables are too small to need it).
SELECT query_id, LEFT(query_text, 100) AS query_text,
       partitions_scanned, partitions_total,
       ROUND(partitions_scanned / NULLIF(partitions_total, 0), 2) AS scan_ratio,
       bytes_spilled_to_local_storage, bytes_spilled_to_remote_storage,
       total_elapsed_time / 1000 AS elapsed_s
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE warehouse_name = 'RETAILFLOW_WH'
  AND start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
ORDER BY total_elapsed_time DESC LIMIT 20;
-- Spilling to local or remote storage means the warehouse ran out of memory for that
-- query: the one case where a bigger warehouse can be cheaper overall.

-- 3. Result cache: the same dashboard query twice in a row. The second run should show
--    "QUERY RESULT REUSE" in its profile and use no warehouse time.
SELECT store_id, SUM(net_revenue) FROM RETAILFLOW.MARTS.FCT_SALES GROUP BY 1 ORDER BY 2 DESC;
SELECT store_id, SUM(net_revenue) FROM RETAILFLOW.MARTS.FCT_SALES GROUP BY 1 ORDER BY 2 DESC;
SELECT query_id, total_elapsed_time, execution_time, bytes_scanned
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION()) ORDER BY start_time DESC LIMIT 3;

-- 4. Credits per day for the RetailFlow warehouse (compute + cloud services).
SELECT DATE_TRUNC('day', start_time) AS usage_date,
       ROUND(SUM(credits_used_compute), 4)        AS compute_credits,
       ROUND(SUM(credits_used_cloud_services), 4) AS cloud_services_credits,
       ROUND(SUM(credits_used), 4)                AS total_credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name = 'RETAILFLOW_WH'
  AND start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY 1;

-- 5. Credits per pipeline component, attributed per query (excludes idle time,
--    which is why it adds up to less than the metering history above).
SELECT COALESCE(TRY_PARSE_JSON(query_tag):component::STRING, query_tag) AS component,
       ROUND(SUM(credits_attributed_compute), 4) AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
WHERE warehouse_name = 'RETAILFLOW_WH'
  AND start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY 2 DESC;

-- 6. Idle cost check: billed credits against credits attributed to queries, per day.
--    The gap is time the warehouse was up with nothing running. With AUTO_SUSPEND = 60
--    each burst of work costs at most about one idle minute.
WITH metered AS (
    SELECT DATE_TRUNC('day', start_time) AS usage_date, SUM(credits_used_compute) AS metered
    FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
    WHERE warehouse_name = 'RETAILFLOW_WH' AND start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
    GROUP BY 1
), attributed AS (
    SELECT DATE_TRUNC('day', start_time) AS usage_date, SUM(credits_attributed_compute) AS attributed
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
    WHERE warehouse_name = 'RETAILFLOW_WH' AND start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
    GROUP BY 1
)
SELECT m.usage_date, ROUND(m.metered, 4) AS metered, ROUND(a.attributed, 4) AS attributed,
       ROUND(m.metered - COALESCE(a.attributed, 0), 4) AS idle_or_overhead
FROM metered m LEFT JOIN attributed a USING (usage_date)
ORDER BY 1;

-- 7. Resource monitor: quota, used and remaining credits this month.
SHOW RESOURCE MONITORS LIKE 'RETAILFLOW_RM';

-- Sizing in one paragraph, for the interview: RetailFlow's daily load is tens of
-- thousands of rows, which an X-Small finishes in seconds. Doubling the size doubles
-- the credits per second; it only pays off when a query spills or is CPU-bound for
-- long enough that the run gets more than twice as fast. Queuing (queued_s above)
-- calls for more concurrency (multi-cluster, Enterprise only), not a bigger size.
