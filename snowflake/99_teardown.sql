-- =====================================================================
-- RetailFlow 99: remove everything this project created. Irreversible.
-- Run as ACCOUNTADMIN.
-- =====================================================================
USE ROLE ACCOUNTADMIN;
DROP USER IF EXISTS RETAILFLOW_SVC;
DROP DATABASE IF EXISTS RETAILFLOW;
DROP WAREHOUSE IF EXISTS RETAILFLOW_WH;
DROP RESOURCE MONITOR IF EXISTS RETAILFLOW_RM;
DROP ROLE IF EXISTS RETAILFLOW_ANALYST;
DROP ROLE IF EXISTS RETAILFLOW_TRANSFORMER;
DROP ROLE IF EXISTS RETAILFLOW_LOADER;
