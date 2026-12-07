-- =====================================================================
-- RetailFlow 04: what the Python loader does, step by step.
-- For learning and debugging only; `python -m retailflow.ingest` runs this for you.
-- PUT only works from SnowSQL / the Python connector, not from a Snowsight worksheet.
-- =====================================================================
USE ROLE RETAILFLOW_LOADER;
USE WAREHOUSE RETAILFLOW_WH;
USE DATABASE RETAILFLOW;

-- Tag every query from this session so its cost and runtime can be traced later.
ALTER SESSION SET QUERY_TAG = '{"app":"retailflow","component":"ingestion","run":"manual"}';

-- 1. Upload the local file to the internal stage (compressed automatically).
PUT 'file://data/landing/sales_2025_01.csv' @RAW.LANDING_STAGE/sales/manual AUTO_COMPRESS = TRUE;
LIST @RAW.LANDING_STAGE/sales/manual;

-- 2. Bulk load with COPY INTO, adding lineage columns from the stage metadata.
COPY INTO RAW.SALES (transaction_id, transaction_ts, store_id, customer_id, product_id,
                     quantity, unit_price, discount_pct, payment_method,
                     _batch_id, _source_file, _source_row, _loaded_at)
FROM (
  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9,
         'manual-batch', 'sales_2025_01.csv', METADATA$FILE_ROW_NUMBER,
         CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
  FROM @RAW.LANDING_STAGE/sales/manual
)
FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
ON_ERROR = 'ABORT_STATEMENT';
-- Running the same COPY again loads 0 rows: Snowflake keeps 64 days of load
-- metadata per table and skips files it has already loaded (unless FORCE = TRUE).

-- 3. Record the file in the ledger with MERGE (insert first time, update on retry).
MERGE INTO OPS.INGESTION_FILES t
USING (SELECT 'manual-checksum' AS checksum, 'sales_2025_01.csv' AS file_name) s
ON t.checksum = s.checksum
WHEN MATCHED THEN UPDATE SET status = 'LOADED', attempts = t.attempts + 1,
                             updated_at = CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
WHEN NOT MATCHED THEN INSERT (checksum, file_name, entity, status, attempts, updated_at)
  VALUES (s.checksum, s.file_name, 'sales', 'LOADED', 1, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ);

-- Check what was loaded.
SELECT _source_file, _batch_id, COUNT(*) AS rows_loaded
FROM RAW.SALES GROUP BY 1, 2 ORDER BY 1;
