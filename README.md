# RetailFlow

An end-to-end retail data pipeline built on **Snowflake** and **dbt**: synthetic point-of-sale
files are validated and bulk-loaded into a raw layer, transformed by dbt into a tested star
schema, monitored through an operations schema, and served to a Streamlit dashboard.

It is a portfolio project for junior Snowflake Data Engineer / Data Ops roles, so the focus is
on things those jobs care about: reliable and idempotent loads, data quality, cost control,
least-privilege access, monitoring and documentation.

> **Status: Core pipeline validated on live Snowflake (December 7, 2026).**
> Initial ingestion, incremental ingestion, idempotency, dbt transformations,
> RSA authentication, RBAC, warehouse monitoring and all five dashboard pages
> have been exercised against a real Snowflake trial account.
> Demo mode remains available through DuckDB without a Snowflake account.
> Optional operational demonstrations are documented separately and remain
> unverified where noted.

## Live validation results

| Metric | Verified result |
| --- | ---: |
| Raw sales records | 50,708 |
| Valid unique transactions | 49,528 |
| Duplicate sales records | 708 |
| Quarantined transactions | 472 |
| Products / historical versions | 500 / 550 |
| CSV files ingested | 17 |
| Total source rows ingested | 56,283 |
| Initial pipeline | 99.67 s |
| Incremental pipeline | 64.39 s |
| Idempotent rerun | 55.79 s |
| dbt models | 23 |
| dbt build results (each run) | 121 pass, 3 expected warnings |
| Local Python tests | 91 passed |
| Live Snowflake tests | 19 passed |
| RBAC access matrix | 14/14 passed |
| Warehouse | X-Small |
| Auto-suspend | 60 seconds |
| Monthly resource monitor quota | 5 credits |

All three live pipeline runs completed successfully.
The final warehouse counts matched the local DuckDB results exactly.
The unchanged-input rerun loaded zero additional files or records.

The 19 live tests were rerun successfully after correcting test configuration,
role visibility assertions and deprecated connector parameters, with no warnings
on the final test run.

See the [live validation checklist](docs/snowflake-validation-checklist.md)
for verified and outstanding operational checks.

## Contents

- [Live validation results](#live-validation-results)
- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Warehouse layers](#warehouse-layers)
- [Data model](#data-model)
- [Data quality strategy](#data-quality-strategy)
- [Snowflake operations features](#snowflake-operations-features)
- [Orchestration and failure handling](#orchestration-and-failure-handling)
- [Dashboard](#dashboard)
- [Getting started (demo mode)](#getting-started-demo-mode)
- [Running on Snowflake](#running-on-snowflake)
- [Testing](#testing)
- [Security](#security)
- [Limitations](#limitations)
- [Future improvements](#future-improvements)
- [Further documentation](#further-documentation)

## Business problem

A retail chain with 25 stores sends daily point-of-sale extracts as CSV files. The files are
messy: transactions are sometimes sent twice, store systems format IDs and payment methods
differently, a few rows have impossible quantities or prices or reference products that do
not exist, and some transactions arrive weeks after they happened.

The business wants trustworthy revenue, margin, store, product and customer reporting. That
needs a pipeline that:

1. loads every file exactly once, even if a run is retried;
2. never silently drops or double-counts a sale;
3. separates bad records with a reason so they can be fixed at the source;
4. shows when loads fail, data goes stale or quality checks break;
5. keeps Snowflake costs small and access tightly scoped.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        GEN["Synthetic POS generator<br/>(Python, seed 42)"] --> CSV[("Landing folder<br/>CSV files")]
    end

    subgraph Ingestion ["Python ingestion"]
        VAL["Validate structure<br/>header, columns, encoding"] --> LEDGER{"Checksum already<br/>in file ledger?"}
        LEDGER -- yes --> SKIP["Skip file"]
        LEDGER -- no --> LOAD["PUT to internal stage<br/>COPY INTO RAW<br/>MERGE ledger"]
    end

    subgraph Snowflake ["Snowflake: RETAILFLOW database"]
        RAW[("RAW<br/>all VARCHAR + lineage")]
        STG["STAGING<br/>clean + type (views)"]
        INT["INTERMEDIATE<br/>dedupe, validate,<br/>quarantine"]
        MARTS[("MARTS<br/>star schema +<br/>analytics marts")]
        OPS[("OPS<br/>pipeline runs, lock, file ledger,<br/>dbt results, corrections")]
        SNAP[("SNAPSHOTS<br/>observed product history")]
    end

    CSV --> VAL
    LOAD --> RAW
    LOAD --> OPS
    RAW --> STG --> INT --> MARTS
    DBT["dbt build<br/>models + tests"] -.-> STG
    DBT -.-> INT
    DBT -.-> MARTS
    DBT -.-> SNAP
    GHA["GitHub Actions<br/>daily + manual, no overlap"] --> VAL
    OPS -- failure --> ALERT["Webhook alert<br/>Slack / Teams"]
    DBT -- run_results.json --> OPS
    MARTS --> DASH["Streamlit dashboard"]
    OPS --> DASH
    ACC["ACCOUNT_USAGE /<br/>INFORMATION_SCHEMA"] --> DASH
```

One command, `python -m retailflow.pipeline`, takes a lock, runs ingestion,
`dbt source freshness` and `dbt build` (models, snapshot and tests in dependency order), stores
the dbt results and the run itself in `OPS`, and sends an alert if anything failed.
The same code runs against Snowflake or, in demo mode, against DuckDB. More detail and the
reasoning behind each choice are in [docs/architecture.md](docs/architecture.md).

## Tech stack

| Area | Tool | Version |
| --- | --- | --- |
| Warehouse | Snowflake (DuckDB only in demo mode) | |
| Ingestion | Python, Snowflake Python Connector | Python 3.13, connector 5.2.0 |
| Transformation | dbt Core with dbt-snowflake (dbt-duckdb for demo mode) | 1.12.8 / 1.12.6 / 1.11.1 |
| Dashboard | Streamlit, Altair | 1.68.0 / 6.3.0 |
| Testing | pytest, dbt data tests and unit tests | pytest 9.2.0 |
| CI and scheduling | GitHub Actions, ruff, actionlint | |

No orchestrator, containers or extra services: the pipeline is one Python entry point, and a
GitHub Actions workflow schedules it ([why not Airflow](docs/architecture.md#github-actions-as-the-scheduler-not-airflow)).

## Warehouse layers

| Schema | Built by | Materialization | Purpose |
| --- | --- | --- | --- |
| `RAW` | Python loader (`COPY INTO`) | tables, append-only | Source data exactly as delivered, every column `VARCHAR`, plus `_batch_id`, `_source_file`, `_source_row`, `_loaded_at` |
| `STAGING` | dbt | views | One model per source: trim, standardise case and formats, cast types safely (`TRY_` functions) |
| `INTERMEDIATE` | dbt | views + `quarantine_sales` table | Deduplicate transactions, apply validation rules, split valid rows from quarantined ones |
| `MARTS` | dbt | tables (`fct_sales` incremental) | Star schema and business-ready aggregates the dashboard reads |
| `SNAPSHOTS` | dbt snapshot | table, never rebuilt | Product master as observed at each run |
| `OPS` | Python + dbt results | tables | Pipeline runs and lock, ingestion runs, per-file ledger, dbt node results, quarantine corrections |

Keeping `RAW` untyped means a badly formatted value never fails a load; it is loaded, kept for
audit and handled by the transformation layer, where it can be tested.

## Data model

```mermaid
erDiagram
    fct_sales }o--|| dim_date : "date_day"
    fct_sales }o--|| dim_stores : "store_id"
    fct_sales }o--|| dim_products : "product_id"
    fct_sales }o--|| dim_products_history : "product_version_key"
    fct_sales }o--|| dim_customers : "customer_id"

    fct_sales {
        varchar transaction_id PK
        timestamp transaction_ts
        date date_day FK
        varchar store_id FK
        varchar product_id FK
        varchar product_version_key FK "version in effect on the sale date"
        varchar customer_id FK "GUEST for guest checkouts"
        varchar payment_method
        integer quantity
        decimal unit_price
        decimal discount_pct
        decimal unit_cost
        decimal gross_amount
        decimal discount_amount
        decimal net_revenue
        decimal cost_amount
        decimal gross_profit
        boolean had_duplicates "sent more than once"
        varchar _source_file
        timestamp _loaded_at
    }
    dim_date {
        date date_day PK
        integer year
        integer quarter
        integer month
        date month_start
        integer day_of_week
        boolean is_weekend
    }
    dim_stores {
        varchar store_id PK
        varchar store_name
        varchar city
        varchar region
        date opened_date
        integer store_size_sqm
    }
    dim_products {
        varchar product_id PK
        varchar product_name
        varchar category
        varchar brand
        decimal list_price
        decimal unit_cost
    }
    dim_products_history {
        varchar product_version_key PK
        varchar product_id
        integer version_number
        varchar category
        decimal list_price
        decimal unit_cost
        date valid_from
        date valid_to "exclusive"
        boolean is_current
    }
    dim_customers {
        varchar customer_id PK
        varchar loyalty_tier
        date signup_date
        varchar city
        boolean is_guest
    }
```

The grain of `fct_sales` is **one row per transaction** (each POS transaction has one product
line).

Products change: in the demo data 50 of the 500 products are repriced from 1 December and 14
of those also move category. `dim_products` is **type 1** (current values, for
filters); `dim_products_history` is **type 2**, one row per version with a validity range
built from the `effective_from` date in the product files. Each sale points at the version in
effect on its date, so November sales keep the old cost and December sales get the new one,
and category reporting uses the category at the time of sale. A dbt snapshot
(`products_snapshot`) additionally records what the product master looked like at each run,
which catches in-place edits the source does not date. [Why both](docs/architecture.md#product-history-dated-scd2-dimension-plus-a-snapshot).

Analytics marts are built on top of the star schema:

| Mart | Grain | Used for |
| --- | --- | --- |
| `mart_daily_revenue` | day × store | KPIs, date and store filters, monthly trend |
| `mart_monthly_revenue` | month | month-over-month growth |
| `mart_store_performance` | store | store ranking, margin, average transaction value |
| `mart_product_performance` | product | top products, revenue rank |
| `mart_category_performance` | category | category share and margin |
| `mart_customer_behavior` | customer | frequency, spend, recency, segments |
| `mart_data_quality_summary` | quality measure | raw vs processed counts, quarantine reasons |
| `mart_quarantine_corrections` | correction | audit of fixed records: who, why, published or not |

Lineage: the dashboard's Lineage page draws it from dbt's `manifest.json`, and
`dbt docs generate && dbt docs serve` (or `make docs`) opens dbt's own graph with tests.

## Data quality strategy

The generator injects known problems at fixed rates and writes their exact counts to
`data/manifest.json`, so the pipeline can be checked against ground truth.

| Injected issue (seed 42) | Count | How the pipeline handles it |
| --- | ---: | --- |
| Duplicate transactions (re-sent rows) | 708 | `int_sales_deduplicated` keeps the latest copy per `transaction_id`, records `copies_received` |
| Invalid quantity (0, negative, non-numeric) | 196 | quarantined as `invalid_quantity` |
| Unknown product reference | 176 | quarantined as `unknown_product` |
| Invalid unit price (0 or negative) | 100 | quarantined as `invalid_unit_price` |
| Inconsistent formatting (case, spacing, ID and date formats) | 2,450 | cleaned in staging macros |
| Inconsistent category labels | per product | mapped by the `category_mapping` seed |
| Late-arriving transactions | 923 | delivered in a later file; picked up because `fct_sales` filters on `_loaded_at`, not on transaction date |
| Guest checkouts (no customer) | 1,006 raw rows | mapped to a `GUEST` customer, not treated as errors |

Layers of protection:

- **Before loading** (Python): exact header match, column count per row, empty or header-only
  files, UTF-8 encoding. A file that fails is recorded as `REJECTED` with the reason and is
  not loaded.
- **On loading**: rows loaded must equal rows in the file, otherwise the transaction is rolled
  back. Files are identified by a SHA-256 checksum, so the same content is never loaded twice.
- **Source tests** (warn): detect duplicates, unexpected payment methods and category labels in
  `RAW`. They warn rather than fail because later layers handle these cases.
- **Model tests** (error): `unique`, `not_null`, `relationships` between the fact and every
  dimension, `accepted_values`, positive quantities and money, discount between 0 and 1.
- **Business rules** (singular tests): net revenue = gross − discount, gross profit = net
  revenue − cost; every raw sales row ends up as exactly one of duplicate, quarantined or
  valid; marts reconcile with `fct_sales`.
- **dbt unit tests** for the cleaning and validation logic.
- **Freshness**: `dbt source freshness` on `raw.sales` (warn after 24 h, error after 72 h).
- **Batch quality gate**: a delivered file with more than 5 % invalid rows (and at least 50
  rows) fails the build before `fct_sales`, so a broken export cannot quietly move revenue
  into quarantine.
- **Quarantine**: invalid rows go to `quarantine_sales` with the reason and their original
  values, file and row number. Nothing is discarded silently. `python -m retailflow.quarantine`
  exports them for correction and re-delivers the fixes as a new file with an audit trail in
  `OPS.QUARANTINE_CORRECTIONS`; the fix replaces the quarantined copy, never adds a second sale.

Latest demo run (fresh clone, `python -m retailflow.pipeline` for the initial release, the
incremental release and once more with no new files): each `dbt build` →
`PASS=121 WARN=3 ERROR=0` over 124 nodes. The 3 warnings are the source-level detection tests
reporting the injected duplicates and format variants, as intended. The data quality mart
matched the generator manifest exactly: 50,708 raw rows = 708 duplicates + 472 quarantined +
49,528 valid.

## Snowflake operations features

Core infrastructure, ingestion, RBAC, authentication and warehouse monitoring have
been validated on live Snowflake. Additional operational demonstrations in
[`snowflake/`](snowflake) remain unverified unless noted in the validation checklist.

- **Warehouse sizing and cost**: one X-Small warehouse, `AUTO_SUSPEND = 60`,
  `AUTO_RESUME = TRUE`, 30-minute statement timeout.
- **Resource monitor** `RETAILFLOW_RM`: 5 credits a month, notify at 75 %, suspend at 90 %,
  suspend immediately at 100 %.
- **RBAC with least privilege**: `RETAILFLOW_LOADER` (write `RAW`/`OPS`, stage access),
  `RETAILFLOW_TRANSFORMER` (read `RAW`, build `STAGING`/`INTERMEDIATE`/`MARTS`),
  `RETAILFLOW_ANALYST` (read `MARTS`/`OPS` and the quarantine table only, plus narrow
  monitoring). Future grants keep new dbt tables accessible.
- **Service user** `RETAILFLOW_SVC` with `TYPE = SERVICE` and key-pair authentication.
- **Bulk loading**: `PUT` to an internal stage, then `COPY INTO` with a transformation that
  adds lineage columns (`METADATA$FILE_ROW_NUMBER`), all inside one transaction with the
  ledger `MERGE`.
- **Idempotency**: checksum file ledger in `OPS`, updated in the same transaction as the
  `COPY INTO`; each load attempt stages to its own folder so `COPY`'s load metadata never skips
  a retry; `fct_sales` is an incremental model with `MERGE` on `transaction_id`.
- **Query tagging**: every session sets a JSON `QUERY_TAG` (`component` = ingestion, dbt,
  dashboard, tests) so cost and runtime can be attributed.
- **Monitoring queries** ([05_monitoring_queries.sql](snowflake/05_monitoring_queries.sql)):
  ingestion runs, rejected files, `COPY_HISTORY`, failed dbt tests, slowest and failed
  queries, warehouse state, credits per day from `WAREHOUSE_METERING_HISTORY`, queueing,
  resource monitor usage.
- **Feature demos**, each stating the edition, role and cost it needs:
  [zero-copy clone](snowflake/06_zero_copy_clone.sql),
  [Time Travel recovery](snowflake/07_time_travel_recovery.sql) (1 day on Standard, up to
  90 on Enterprise), [dev database isolated from prod](snowflake/08_dev_prod_isolation.sql)
  by a developer role with no production grants (plus a `snowflake_dev` dbt target),
  [performance and credits](snowflake/09_performance_and_credits.sql) (pruning, spilling,
  result cache, credits per component and idle cost) and
  [least-privilege checks](snowflake/10_access_validation.sql), automated as a 14-case access
  matrix in the live tests.

## Orchestration and failure handling

- **Scheduling**: [pipeline.yml](.github/workflows/pipeline.yml) runs daily and on demand. It
  runs demo mode unless the repository variable `RETAILFLOW_SNOWFLAKE_ENABLED` is `true`, so no
  credits are spent by accident. The job summary shows the run history; generated data and
  dbt artifacts are uploaded.
- **No overlapping runs**: a GitHub concurrency group, plus a lease lock in
  `OPS.PIPELINE_LOCK` for runs started anywhere else. The second run exits with code 3 and is
  recorded as `SKIPPED`; a lock left by a crashed run expires after two hours.
- **Retries**: connection and load errors of the network kind are retried with back-off;
  `dbt build` gets one `dbt retry` when every error looks transient. Data problems are never
  retried, they fail and alert.
- **Run history**: every run is a row in `OPS.PIPELINE_RUNS` (trigger, mode, status, duration,
  failed step, error). `python -m retailflow.run_tracking --last 10` prints it.
- **Alerts**: set `RETAILFLOW_ALERT_WEBHOOK_URL` to a Slack or Teams webhook;
  `RETAILFLOW_NOTIFY_ON` = `failure` (default), `always` or `never`.
- **Failure drills**: `python -m retailflow.scenarios` breaks the pipeline nine ways on a
  throwaway database (duplicate file, malformed file, interrupted load, failed dbt, late
  arrivals, failed quality gate, bad resend, concurrent runs, safe rerun), checks the outcome,
  recovers as the runbook says and checks again. Latest result: 9 of 9 passed, details in
  [docs/failure-scenarios.md](docs/failure-scenarios.md).

## Dashboard

`streamlit run dashboard/app.py` opens five pages. Every number comes from the warehouse
(DuckDB in demo mode, Snowflake as the analyst role otherwise); nothing is simulated.

| Page | What it shows |
| --- | --- |
| Business Overview | revenue, profit and margin, monthly trend, revenue by store, top products, categories |
| Data Quality | raw vs processed counts, quarantine by reason, invalid % per delivered file, dbt test outcomes per build, quarantine corrections |
| Pipeline Operations | run history with durations, failures and the run that recovered each one, file ledger, dbt results; on Snowflake also warehouse state, query performance and credits |
| Product History | each product's versions, and monthly unit cost by the version in effect |
| Lineage | the dbt graph from `manifest.json`, upstream and downstream of any model |

Account-level views (query history, credits) are empty in demo mode rather than simulated.

### Live Snowflake dashboard screenshots

Captured on December 7, 2026, using the live Snowflake warehouse
with synthetic retail data.

#### Data Quality

![Data Quality](docs/screenshots/02-data-quality.png)

#### Pipeline Operations

![Pipeline Operations](docs/screenshots/03-pipeline-operations.png)

<details>
<summary>Business Overview</summary>

![Business Overview](docs/screenshots/01-business-overview.png)

</details>

<details>
<summary>Product History (SCD Type 2)</summary>

![Product History](docs/screenshots/04-product-history.png)

</details>

<details>
<summary>dbt Model Lineage</summary>

![Lineage](docs/screenshots/05-lineage.png)

</details>


## Getting started (demo mode)

Demo mode needs only Python 3.13 (3.11+ should work) and runs on a laptop in about a minute.
The dashboard shows a "Demo mode" banner, and Snowflake-only metrics (warehouse, credits,
query history) are left empty rather than simulated.

```bash
git clone https://github.com/CaNNiC2/retailflow.git
cd retailflow
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# 1. Initial release: stores, products, customers and Jan–Nov sales
python -m retailflow.generate --release initial
python -m retailflow.pipeline

# 2. Incremental release: December sales plus late-arriving November rows
python -m retailflow.generate --release incremental
python -m retailflow.pipeline          # loads only the 3 new files

# 3. Dashboard
streamlit run dashboard/app.py
```

Running `python -m retailflow.pipeline` again without new files loads nothing and leaves every
number unchanged. The same steps are available as `make data-initial`, `make pipeline`,
`make data-incremental`, `make dashboard`; `make clean-demo` starts over.

Useful dbt commands (from `dbt/`, with `DBT_PROFILES_DIR=.`):

```bash
dbt build                     # models + tests
dbt test --select fct_sales   # tests for one model
dbt docs generate && dbt docs serve
```

## Running on Snowflake

Short version (full steps with explanations in
[docs/snowflake-setup.md](docs/snowflake-setup.md)):

1. Create a Snowflake trial account (Enterprise edition, any cloud/region).
2. Run `snowflake/01_platform.sql`, `02_raw_and_ops_objects.sql` and `03_rbac.sql` in a
   Snowsight worksheet as `ACCOUNTADMIN`. Scripts `04`–`10` are monitoring queries and
   optional feature demos.
3. Generate a key pair with `openssl` and attach the public key to `RETAILFLOW_SVC`.
4. `cp .env.example .env`, set `RETAILFLOW_MODE=snowflake`, `SNOWFLAKE_ACCOUNT` and
   `SNOWFLAKE_PRIVATE_KEY_PATH`.
5. `cd dbt && DBT_PROFILES_DIR=. DBT_TARGET=snowflake dbt debug`
6. `python -m retailflow.pipeline`, then `RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake`
   and `streamlit run dashboard/app.py`.
7. Work through [docs/snowflake-validation-checklist.md](docs/snowflake-validation-checklist.md)
   and record each result. Keep the key in GitHub secrets, never in the repository.

## Testing

```bash
pytest                                    # unit + local integration, Snowflake tests skip
pytest tests/unit                         # ~2 s
pytest tests/integration                  # ~4.5 min, full pipeline and drills on DuckDB
RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake   # live account only
```

| Suite | What it covers | Status |
| --- | --- | --- |
| Unit (64 tests) | config and secret handling, generator determinism and injected-issue counts, file validation, dbt results parsing, Snowflake loader contract (SQL sequence and rollback against a fake connector, DDL matches the Python schema), setup-script contract (teardown drops everything, unrun scripts are labelled), lock, retries, alerts, run tracking, quarantine correction checks, lineage | pass |
| Local integration (27 tests) | ingestion idempotency, rejected files, row reconciliation; full pipeline initial + incremental + re-run on DuckDB with dbt build, manifest reconciliation, late arrivals, SCD2 history and snapshot; each of the five dashboard pages renders | pass |
| dbt (124 nodes in `dbt build`) | 96 data tests, 3 unit tests, 23 models, 1 seed, 1 snapshot | 121 pass, 3 warn by design |
| Failure drills (9 scenarios) | `python -m retailflow.scenarios`, see [failure-scenarios.md](docs/failure-scenarios.md) | 9 pass |
| Snowflake live (19 tests) | objects exist, warehouse settings, stage `PUT`/read, `dbt debug`, and a 14-case least-privilege access matrix | **19 passed on live Snowflake** |

Local validation: 91 passed, 19 live tests skipped by default.
Separate live validation: 19 passed, 91 deselected.

GitHub Actions ([ci.yml](.github/workflows/ci.yml)) runs ruff, the unit and integration
suites, and `dbt parse --target snowflake` (which compiles the Snowflake project without
connecting) on every push and pull request.

## Security

- No credentials are committed. `.env`, private keys (`*.p8`, `*.pem`) and the local DuckDB
  file are git-ignored; `dbt/profiles.yml` contains only `env_var()` lookups.
- The service user authenticates with a key pair; `TYPE = SERVICE` blocks passwords. Key
  rotation uses the second key slot, so there is no downtime.
- Each component connects with its own role, so the dashboard cannot read raw data and the
  loader cannot change models.
- Config errors name the missing variable, never its value.
- CI never receives Snowflake credentials. The scheduled workflow reads them from GitHub
  secrets only when Snowflake mode is switched on; live tests are opt-in and manual.
- Developers work in a cloned dev database through a role that has no production grants.

## Limitations

- Core Snowflake integration is validated. Time Travel, zero-copy cloning,
  development isolation, live failure drills and Snowflake-mode GitHub Actions
  remain unverified on a live account.
- The data is synthetic. Its distributions are plausible, not realistic, so the business
  numbers on the dashboard mean nothing.
- One product per transaction keeps the model simple; real POS data has baskets with many
  lines (an order header + order line model).
- Product history is type 2, customers are still type 1 (overwritten on each load).
- Quarantine corrections are applied by an operator running a command, not automatically.
- The dev database is one clone refreshed by hand; there is no per-branch environment.
- Alerts go to a single webhook; there is no paging or on-call escalation.
- Demo mode uses DuckDB, which differs from Snowflake in places (for example `delete+insert`
  instead of `MERGE` for the incremental model). The differences are isolated in dbt macros.

## Future improvements

- Complete the outstanding operational demonstrations in the
  [validation checklist](docs/snowflake-validation-checklist.md).
- Investigate unnecessary fact-model reprocessing on unchanged-input runs.
- Run the dbt build per pull request in a zero-copy clone (slim CI with `state:modified+`).
- SCD type 2 for customers.
- Order header / order line model for multi-item baskets.
- Elementary or dbt artifacts tables for richer test history.

## Further documentation

- [docs/architecture.md](docs/architecture.md): design decisions and trade-offs
- [docs/snowflake-setup.md](docs/snowflake-setup.md): connecting a Snowflake trial account
- [docs/operations-runbook.md](docs/operations-runbook.md): what to do when something breaks
- [docs/failure-scenarios.md](docs/failure-scenarios.md): the nine failure drills and their latest results
- [docs/snowflake-validation-checklist.md](docs/snowflake-validation-checklist.md): what to verify on a live account
- [docs/interview-guide.md](docs/interview-guide.md): concepts and practice questions
