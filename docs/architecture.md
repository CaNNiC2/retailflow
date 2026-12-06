# Architecture and design decisions

This page explains how RetailFlow is put together and why. Each section ends with the
trade-off that was accepted, because that is usually what an interviewer asks about.

## Flow

```mermaid
sequenceDiagram
    autonumber
    participant G as Generator
    participant L as Landing folder
    participant I as Python ingestion
    participant S as Snowflake (RAW, OPS)
    participant D as dbt
    participant M as Snowflake (STAGING to MARTS)
    participant UI as Streamlit

    G->>L: CSV files + manifest.json
    I->>S: INSERT ingestion run (RUNNING)
    loop each file, reference data first
        I->>I: validate header, columns, encoding, compute SHA-256
        I->>S: checksum in ledger with LOADED?
        alt already loaded
            I->>I: skip
        else new file
            I->>S: PUT file to LANDING_STAGE under entity/checksum
            I->>S: one transaction: COPY INTO RAW, check row count, MERGE ledger
        end
    end
    I->>S: UPDATE run status (SUCCESS, PARTIAL or FAILED)
    D->>S: dbt source freshness
    D->>M: dbt build (models and tests in DAG order)
    D->>S: run_results.json into OPS.DBT_RUN_RESULTS
    UI->>M: read MARTS
    UI->>S: read OPS + monitoring views
```

## Components

| Path | Responsibility |
| --- | --- |
| `retailflow/generate.py` | Deterministic synthetic data (seed 42) with injected issues; writes the expected counts to `data/manifest.json` |
| `retailflow/validation.py` | Structural checks before anything is loaded; SHA-256 checksum |
| `retailflow/loaders.py` | `SnowflakeLoader` (`PUT` + `COPY INTO`) and `DuckDBLoader` (demo) behind one interface; both write the same `OPS` tables |
| `retailflow/ingest.py` | Orders files, skips loaded ones, records each run and file |
| `retailflow/pipeline.py` | Ingestion → `dbt source freshness` → `dbt build` → store dbt results |
| `retailflow/dbt_results.py` | Flattens `run_results.json` / `sources.json` into `OPS.DBT_RUN_RESULTS` |
| `snowflake/*.sql` | Platform, objects, RBAC, manual load walkthrough, monitoring queries, teardown |
| `dbt/` | Sources, staging, intermediate, marts, macros, seeds, tests |
| `dashboard/` | Streamlit app; reads only `MARTS`, `OPS` and the quarantine table |

## Decisions

### ELT, with Python only for loading

Python moves files into `RAW` and does nothing else to the data. All cleaning and business
logic is SQL in dbt, inside the warehouse. That keeps logic in one place, makes it testable
with dbt tests, and lets Snowflake's compute do the work. The cost is that bad data reaches
the warehouse before it is checked, which is why `RAW` is untyped and quarantine exists.

### Untyped RAW layer with lineage columns

Every `RAW` column is `VARCHAR`. A value like `"two"` in a quantity column would fail a typed
`COPY INTO` and stop the whole file; here it is loaded and quarantined with a reason instead.
Each row also gets `_batch_id`, `_source_file`, `_source_row` and `_loaded_at`, so any number on
the dashboard can be traced back to a line in a file. Trade-off: staging has to cast
everything, using `TRY_` functions so a bad value becomes `NULL` and is caught by validation.

### Bulk loading with `PUT` + `COPY INTO`

Row-by-row `INSERT`s are slow and expensive on Snowflake (each one is a small transaction on
immutable micro-partitions). `PUT` uploads the compressed file to an internal stage and
`COPY INTO` loads it in parallel. The `COPY` uses a `SELECT` transformation to add the lineage
columns from `METADATA$FILE_ROW_NUMBER`. An internal stage was chosen over S3 to avoid needing
a cloud account; switching to an external stage changes only the `PUT` step.

### Idempotency at two levels

1. **Files**: the ledger `OPS.INGESTION_FILES` is keyed by the file's SHA-256 checksum, not its
   name, so a renamed copy is still detected and a corrected file with the same name is still
   loaded. The `COPY INTO`, the row-count check and the ledger `MERGE` run in one transaction,
   so a crash cannot leave rows loaded without a ledger entry (or the reverse). Snowflake's
   own load metadata (64 days) is a second guard.
2. **Rows**: `fct_sales` is incremental with `unique_key = transaction_id`; on Snowflake dbt
   generates a `MERGE`, so a transaction sent again updates its row instead of adding one.

Re-running the pipeline with no new files changes nothing; the integration tests check this.

### Incremental fact filtered on load time, not transaction time

`fct_sales` processes rows where `_loaded_at` is later than the latest already in the table.
Filtering on `transaction_ts` would miss late arrivals: a November sale that arrives in the
December file has an old timestamp. Trade-off: staging and intermediate are views over all of
`RAW`, so deduplication still scans every row; at 50k rows this costs nothing, at billions you
would make the deduplication incremental too.

### Quarantine instead of filtering or failing

Invalid rows are kept in `quarantine_sales` with the reason, original values and source
location. Failing the build would block all reporting for a handful of bad rows; filtering
silently would hide revenue. A singular test proves that raw rows = duplicates + quarantined +
valid, so nothing can disappear unnoticed.

### Warn vs error tests

Tests on `RAW` that detect problems the pipeline is designed to handle (duplicates, format
variants) are `severity: warn`: they make the problem visible without stopping the build.
Tests on models the business uses (`fct_sales`, dimensions, marts) are errors, because a
failure there means wrong numbers.

### Separate roles per component

The loader, dbt and the dashboard each connect with their own role. If the dashboard's
credentials leaked, they could read marts but not raw customer data or change any table.
One service user holds all three roles here to keep setup short; production would use one
service user per component.

### Demo mode on DuckDB

To keep the project runnable without a Snowflake account, the same code can target a local
DuckDB file. The differences are kept small and explicit:

| Concern | Snowflake | DuckDB (demo) |
| --- | --- | --- |
| Load | `PUT` + `COPY INTO` | `INSERT ... SELECT FROM read_csv(...)` |
| Incremental strategy | `merge` | `delete+insert` |
| Safe timestamp parsing | `TRY_TO_TIMESTAMP_NTZ` | `TRY_STRPTIME` (via `adapter.dispatch`) |
| Monitoring | `INFORMATION_SCHEMA`, `ACCOUNT_USAGE`, `SHOW` | not available; the dashboard says so |

DuckDB is a convenience for development and CI, not part of the production design.

### No orchestrator

A single `python -m retailflow.pipeline` call is enough at this scale. Adding Airflow would
add services to run and explain without changing what the pipeline does. The entry point
returns a non-zero exit code on failure, so any scheduler can call it.

## Cost model

- X-Small warehouse: 1 credit per hour while running, billed per second after the first minute.
- `AUTO_SUSPEND = 60` stops billing a minute after the last query.
- A full demo-sized run is a few minutes of compute at most; the 5-credit resource monitor
  suspends the warehouse long before a mistake becomes expensive.
- The dashboard caches query results for 5 minutes so browsing it does not keep the warehouse
  awake.
