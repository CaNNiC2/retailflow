# Operations runbook

How to check that RetailFlow is healthy and what to do when it is not. Queries use Snowflake
names; in demo mode the same tables exist in the local DuckDB file in lower case
(`ops.ingestion_runs` etc.).

## Daily health check (5 minutes)

1. Open the dashboard's **Pipeline Operations** page, or run
   `python -m retailflow.run_tracking --last 10`. The latest pipeline run should be
   `SUCCESS`, and any failure should be followed by a successful run (the "Failures and what
   happened next" table). In GitHub Actions the same table is in each run's job summary.
2. **Data Quality** page: "Every raw row is accounted for" should be green, failed dbt tests
   should be 0, and the 3 warnings should be the known source detection tests.
3. Freshness: `OPS.DBT_RUN_RESULTS` rows with `resource_type = 'source_freshness'` should be
   `pass`.
4. Snowflake only: credits per day (query 8) and resource monitor usage (query 10) look normal;
   no queued load on the warehouse (query 9).

## What the statuses mean

| Table | Status | Meaning |
| --- | --- | --- |
| `OPS.PIPELINE_RUNS` | `SUCCESS` | ingestion, freshness check and `dbt build` all passed |
| | `PARTIAL` | some files rejected or failed, the rest loaded and modelled |
| | `FAILED` | a step failed; `failed_step` says which (ingestion, source_freshness, dbt_build) |
| | `SKIPPED` | another run held the lock, so this one did nothing (exit code 3) |
| `OPS.INGESTION_RUNS` | `SUCCESS` | every file was loaded or already loaded before |
| | `PARTIAL` | some files loaded, at least one rejected or failed; dbt still runs |
| | `FAILED` | nothing loaded because every new file failed, or the run crashed; dbt is not run |
| | `RUNNING` | in progress, or the process died before it could finish (see below) |
| `OPS.INGESTION_FILES` | `LOADED` | in `RAW`; will never be loaded again |
| | `REJECTED` | failed structural validation; nothing loaded |
| | `FAILED` | passed validation but the load failed and was rolled back |

The pipeline exits with a non-zero code when ingestion fails completely, `dbt build` fails or
source freshness reaches its error threshold, so a scheduler sees it. Exit code 3 means the
run was skipped because another one was in progress; the GitHub Actions workflow reports that
as a notice, not a failure. A `PARTIAL` run exits 0
(the good files were loaded and modelled), so also alert on `OPS.INGESTION_RUNS.status`.
Logs are JSON lines on stdout with `run_id`, file name and checksum, so they can be searched
or shipped to a log tool.

## Incidents

### A file was rejected

```sql
SELECT file_name, entity, error_message, attempts, updated_at
FROM RETAILFLOW.OPS.INGESTION_FILES
WHERE status = 'REJECTED' ORDER BY updated_at DESC;
```

`error_message` says what was wrong (missing or extra columns, wrong column count on a given
line, empty file, not UTF-8, unknown file name). Nothing from the file was loaded.

1. Send the reason to the source owner and ask for a corrected file.
2. Put the corrected file in the landing folder and run `python -m retailflow.pipeline`.
   It has a new checksum, so it is loaded as a new file. The old `REJECTED` row stays as the
   audit trail.

A rejected file is not retried: its checksum is remembered, so the same bad content left in
the landing folder is skipped on later runs instead of failing (and alerting) every time.
A `FAILED` file, by contrast, is retried on every run, because the cause (a lost connection,
a missing grant) may be gone by then.

### A file failed to load

`status = 'FAILED'` with an error from the database (lost connection, permission denied,
row-count mismatch). The `COPY INTO` and the ledger update run in one transaction, so a
failed file left no rows in `RAW`.

1. Read `error_message`. A row-count mismatch means Snowflake parsed a different number of rows
   than the validator counted (often a quoting problem in the CSV). Read the staged file
   directly to see how Snowflake splits it:

   ```sql
   SELECT METADATA$FILE_ROW_NUMBER, $1, $2, $3
   FROM @RETAILFLOW.RAW.LANDING_STAGE/sales/ (FILE_FORMAT => 'RETAILFLOW.RAW.CSV_FORMAT')
   WHERE METADATA$FILENAME ILIKE '%sales_2025_12%' LIMIT 100;
   ```
2. Permission errors: compare the role's grants with `snowflake/03_rbac.sql`.
3. Fix the cause and re-run the pipeline; the file is retried automatically.

### A run is stuck in RUNNING

The process was killed before it could record the end of the run (machine restart, timeout).
Files that finished loading are already `LOADED`; a file in progress was rolled back. Its
lock in `OPS.PIPELINE_LOCK` is released automatically: a new run takes over a lock older than
`RETAILFLOW_LOCK_STALE_AFTER_S` (2 hours by default) and logs that it did. Until then new runs
are `SKIPPED`. To release it sooner, after making sure no run is really active:

```sql
UPDATE RETAILFLOW.OPS.PIPELINE_LOCK SET run_id = NULL, acquired_at = NULL;
```

Then re-run the pipeline. Mark the old run so it no longer looks active:

```sql
UPDATE RETAILFLOW.OPS.INGESTION_RUNS
SET status = 'FAILED', error_message = 'process stopped before finishing', finished_at = CURRENT_TIMESTAMP()
WHERE status = 'RUNNING' AND started_at < DATEADD('hour', -2, CURRENT_TIMESTAMP());
UPDATE RETAILFLOW.OPS.PIPELINE_RUNS
SET status = 'FAILED', error_message = 'process stopped before finishing', finished_at = CURRENT_TIMESTAMP()
WHERE status = 'RUNNING' AND started_at < DATEADD('hour', -2, CURRENT_TIMESTAMP());
```

### A dbt test failed

```sql
SELECT node_name, status, failures, message
FROM RETAILFLOW.OPS.DBT_RUN_RESULTS
WHERE status IN ('fail', 'error')
  AND invocation_id = (SELECT invocation_id FROM RETAILFLOW.OPS.DBT_RUN_RESULTS
                       ORDER BY generated_at DESC LIMIT 1);
```

Reproduce and see the failing rows:

```bash
cd dbt && DBT_PROFILES_DIR=. dbt test --select <node_name> --store-failures
```

| Failing test | What it usually means |
| --- | --- |
| `unique` / `not_null` on `fct_sales` | Deduplication or validation logic changed, or a new kind of bad value is passing validation |
| `relationships` from `fct_sales` | A sale references a store, product or customer missing from the dimension; reference file not loaded yet or a new code format |
| `assert_all_raw_sales_accounted_for` | Rows are being lost or double counted between `RAW` and `fct_sales`; treat as a release blocker |
| `assert_marts_reconcile_with_fct` | A mart was built from stale data or its aggregation changed |
| `assert_net_revenue_calculation` | Money logic or rounding changed |
| `accepted_values` on a source (warn) | The source system started sending a new value; decide whether to map it (seed or staging macro) or quarantine it |

Because `dbt build` runs tests right after each model, a failing test stops the models that
depend on it, so the dashboard keeps showing the last good marts instead of wrong numbers.

### A file is mostly invalid (publishing blocked)

The singular test `assert_sales_file_invalid_rate_below_threshold` fails when one delivered
sales file has more than 5 % invalid rows (files under 50 rows are ignored). It runs before
`fct_sales`, so `dbt build` stops and the dashboard keeps yesterday's numbers instead of
showing a sudden revenue drop.

1. `python -m retailflow.quarantine list` (or the Data Quality page's per-file chart) shows
   which file and which `dq_issue`.
2. If the export was broken, ask for a new file. If the rows can be fixed, follow "Fix
   quarantined rows" below.
3. Only after review, publish anyway with a higher threshold for one run:
   `cd dbt && DBT_PROFILES_DIR=. dbt build --vars '{"max_invalid_rate_per_file": 0.5}'`.

### Fix quarantined rows

Quarantined transactions can be corrected without editing `RAW`. The correction is delivered
as a new file, so `RAW` keeps every version and the fix has an audit trail.

```bash
python -m retailflow.quarantine list --issue invalid_quantity
python -m retailflow.quarantine export --out corrections.csv     # edit the values in a spreadsheet
python -m retailflow.quarantine apply corrections.csv --by "your name"
python -m retailflow.pipeline                                     # loads and publishes the fix
```

`apply` checks every corrected row with the same rules as the pipeline and refuses the whole
file if any row is still invalid. It then writes `sales_correction_<timestamp>.csv` to the
landing folder and records who changed what, and why, in `OPS.QUARANTINE_CORRECTIONS`.
Because `fct_sales` keeps one row per `transaction_id`, a corrected transaction replaces its
quarantined copy and is never counted twice. `MARTS.MART_QUARANTINE_CORRECTIONS` (and the
Data Quality page) shows each correction as `pending_load`, `published` or
`still_quarantined`. In Snowflake mode, `apply` connects with the transformer role.

### A run was SKIPPED

Another run held the pipeline lock (two schedules, or a manual run during the scheduled one).
Nothing was changed. If it keeps happening, look for a run stuck in `RUNNING` (above).

### Alerts

With `RETAILFLOW_ALERT_WEBHOOK_URL` set (a Slack or Teams incoming webhook), every `FAILED`
or `PARTIAL` run posts the run id, the failed step and the error. `RETAILFLOW_NOTIFY_ON=always`
also reports successes, `never` turns it off. A failure to send the alert is logged and never
fails the pipeline itself. In GitHub Actions, store the URL as a secret of the same name.

### Recovering data changed by mistake (Snowflake)

dbt rebuilds most models, so a bad model run is fixed by fixing the code and rerunning. The
tables dbt cannot recreate are `RAW`, `OPS`, the incremental `FCT_SALES` and the `SNAPSHOTS`
schema. For those, Time Travel recovers the table as it was before the bad statement:
`snowflake/07_time_travel_recovery.sql` walks through it on a clone. Retention is 1 day on
Standard edition, up to 90 days on Enterprise.

### Source data is stale

`dbt source freshness` warns when the newest `_loaded_at` in `raw.sales` is older than 24 hours
and errors after 72 hours. Check whether files arrived in the landing folder, whether the
pipeline ran (scheduler logs) and whether the last run loaded anything.

### Many rows quarantined

```sql
SELECT dq_issue, _source_file, COUNT(*)
FROM RETAILFLOW.INTERMEDIATE.QUARANTINE_SALES
GROUP BY 1, 2 ORDER BY 3 DESC;
```

A spike from a single file points to a problem in that delivery; spread across files it points
to a change in the source system or in reference data (for example new products not yet in
`products.csv`). Quarantined rows keep their original values and file row number, so the
source owner can correct and resend them.

### Credits or cost spike

1. Credits per day (query 8) and the resource monitor (query 10).
2. Slowest queries by tag (query 5): `component` in the query tag tells whether ingestion,
   dbt or the dashboard caused it.
3. Check the warehouse is still X-Small with `AUTO_SUSPEND = 60` (query 7); someone may have
   resized it.

If the resource monitor suspended the warehouse, nothing runs until the next month or until
an `ACCOUNTADMIN` raises the quota:

```sql
ALTER RESOURCE MONITOR RETAILFLOW_RM SET CREDIT_QUOTA = 10;
```

### Full reload

Only needed if `RAW` itself is wrong. It is destructive, so take a zero-copy clone first:

```sql
CREATE DATABASE RETAILFLOW_BACKUP CLONE RETAILFLOW;
TRUNCATE TABLE RETAILFLOW.RAW.SALES;
DELETE FROM RETAILFLOW.OPS.INGESTION_FILES WHERE entity = 'sales';
```

Then `python -m retailflow.pipeline` followed by
`cd dbt && DBT_PROFILES_DIR=. dbt build --full-refresh` to rebuild the incremental fact.
`TRUNCATE` (unlike `DELETE`) also clears Snowflake's 64-day load metadata for the table, so
`COPY INTO` accepts the same files again.

## Practising incidents

`python -m retailflow.scenarios` runs nine failure drills for real against a throwaway
DuckDB database (duplicate file, malformed file, interrupted load, failed dbt, late arrivals,
failed quality gate, bad resend, concurrent runs, safe rerun). Each breaks something, checks
what the pipeline did, recovers the way this runbook says and checks again. Results from the
last run are in [failure-scenarios.md](failure-scenarios.md).

## Escalation checklist

When asking for help, include: the pipeline `run_id`, the dbt `invocation_id`, the failing
node or file, the `error_message`, and the query tag of any slow or failed Snowflake query.
