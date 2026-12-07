-- =====================================================================
-- RetailFlow 05: operational monitoring queries
-- Most run as RETAILFLOW_ANALYST. ACCOUNT_USAGE views lag by up to ~3 hours;
-- INFORMATION_SCHEMA table functions are near real time but cover less history.
-- =====================================================================
USE WAREHOUSE RETAILFLOW_WH;
USE DATABASE RETAILFLOW;

-- 1. Latest ingestion runs and their outcome.
SELECT run_id, status, started_at, DATEDIFF('second', started_at, finished_at) AS duration_s,
       files_loaded, files_skipped, files_failed, rows_loaded, error_message
FROM OPS.INGESTION_RUNS ORDER BY started_at DESC LIMIT 20;

-- 2. Files that were rejected or failed to load, with the reason.
SELECT file_name, entity, status, attempts, error_message, updated_at
FROM OPS.INGESTION_FILES WHERE status <> 'LOADED' ORDER BY updated_at DESC;

-- 3. Snowflake's own view of COPY INTO loads in the last 7 days (near real time).
SELECT file_name, status, row_count, row_parsed, first_error_message, last_load_time
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
       TABLE_NAME => 'RAW.SALES',
       START_TIME => DATEADD('day', -7, CURRENT_TIMESTAMP())))
ORDER BY last_load_time DESC;

-- 4. Failed dbt tests from the latest dbt invocation.
SELECT node_name, status, failures, message
FROM OPS.DBT_RUN_RESULTS
WHERE resource_type = 'test' AND status IN ('fail', 'error', 'warn')
  AND invocation_id = (SELECT invocation_id FROM OPS.DBT_RUN_RESULTS
                       ORDER BY generated_at DESC LIMIT 1);

-- 5. Slowest RetailFlow queries on the warehouse (last 7 days, needs MONITOR on the warehouse).
SELECT query_id, query_tag, LEFT(query_text, 120) AS query_text, execution_status,
       total_elapsed_time / 1000 AS elapsed_s, queued_overload_time / 1000 AS queued_s,
       bytes_scanned, rows_produced, start_time
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_WAREHOUSE(
       WAREHOUSE_NAME => 'RETAILFLOW_WH', RESULT_LIMIT => 1000))
WHERE query_tag ILIKE '%retailflow%'
ORDER BY total_elapsed_time DESC LIMIT 20;

-- 6. Failed queries (errors), newest first.
SELECT start_time, query_tag, error_code, error_message, LEFT(query_text, 120) AS query_text
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_WAREHOUSE(
       WAREHOUSE_NAME => 'RETAILFLOW_WH', RESULT_LIMIT => 1000))
WHERE execution_status = 'FAIL' ORDER BY start_time DESC;

-- 7. Warehouse state, size and auto-suspend setting.
SHOW WAREHOUSES LIKE 'RETAILFLOW_WH';

-- 8. Credits used per day (last 30 days). Source: ACCOUNT_USAGE (needs SNOWFLAKE.USAGE_VIEWER).
SELECT DATE_TRUNC('day', start_time) AS usage_date,
       SUM(credits_used) AS credits_used,
       SUM(credits_used_compute) AS credits_compute,
       SUM(credits_used_cloud_services) AS credits_cloud_services
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name = 'RETAILFLOW_WH'
  AND start_time >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY 1;

-- 9. Is the warehouse overloaded? Queued load > 0 means queries waited for compute.
SELECT DATE_TRUNC('hour', start_time) AS hour, AVG(avg_running) AS avg_running,
       AVG(avg_queued_load) AS avg_queued
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_LOAD_HISTORY
WHERE warehouse_name = 'RETAILFLOW_WH' AND start_time >= DATEADD('day', -7, CURRENT_TIMESTAMP())
GROUP BY 1 ORDER BY 1 DESC;

-- 10. Resource monitor quota and usage this period.
SHOW RESOURCE MONITORS LIKE 'RETAILFLOW_RM';
