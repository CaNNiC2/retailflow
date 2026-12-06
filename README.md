# RetailFlow

An end-to-end retail data pipeline built on **Snowflake** and **dbt**: synthetic point-of-sale
files are validated and bulk-loaded into a raw layer, transformed by dbt into a tested star
schema, monitored through an operations schema, and served to a Streamlit dashboard.

It is a portfolio project for junior Snowflake Data Engineer / Data Ops roles, so the focus is
on things those jobs care about: reliable and idempotent loads, data quality, cost control,
least-privilege access, monitoring and documentation.

> **Status: Snowflake code written, not yet run against a Snowflake account.**
> Everything in this repository runs end to end in **demo mode**, which uses a local DuckDB
> file in place of Snowflake so the project works without an account. The Snowflake path
> (setup SQL, `PUT` + `COPY INTO` loader, dbt-snowflake target, dashboard queries) is
> implemented and covered by contract tests, but has not been executed against a live
> account yet. [docs/snowflake-setup.md](docs/snowflake-setup.md) explains how to do that on
> a free trial.

## Contents

- [Business problem](#business-problem)
- [Architecture](#architecture)
- [Tech stack](#tech-stack)
- [Warehouse layers](#warehouse-layers)
- [Data model](#data-model)
- [Data quality strategy](#data-quality-strategy)
- [Snowflake operations features](#snowflake-operations-features)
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
        OPS[("OPS<br/>ingestion runs, file ledger,<br/>dbt results")]
    end

    CSV --> VAL
    LOAD --> RAW
    LOAD --> OPS
    RAW --> STG --> INT --> MARTS
    DBT["dbt build<br/>models + tests"] -.-> STG
    DBT -.-> INT
    DBT -.-> MARTS
    DBT -- run_results.json --> OPS
    MARTS --> DASH["Streamlit dashboard"]
    OPS --> DASH
    ACC["ACCOUNT_USAGE /<br/>INFORMATION_SCHEMA"] --> DASH
```

One command, `python -m retailflow.pipeline`, runs ingestion, `dbt source freshness`,
`dbt build` (models and tests in dependency order) and stores the dbt results in `OPS`.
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
| CI | GitHub Actions, ruff | |

No orchestrator, containers or extra services: the pipeline is one Python entry point that a
scheduler (cron, GitHub Actions, Snowflake tasks or Airflow later) can call.

## Warehouse layers

| Schema | Built by | Materialization | Purpose |
| --- | --- | --- | --- |
| `RAW` | Python loader (`COPY INTO`) | tables, append-only | Source data exactly as delivered, every column `VARCHAR`, plus `_batch_id`, `_source_file`, `_source_row`, `_loaded_at` |
| `STAGING` | dbt | views | One model per source: trim, standardise case and formats, cast types safely (`TRY_` functions) |
| `INTERMEDIATE` | dbt | views + `quarantine_sales` table | Deduplicate transactions, apply validation rules, split valid rows from quarantined ones |
| `MARTS` | dbt | tables (`fct_sales` incremental) | Star schema and business-ready aggregates the dashboard reads |
| `OPS` | Python + dbt results | tables | Ingestion runs, per-file ledger, dbt node results |

Keeping `RAW` untyped means a badly formatted value never fails a load; it is loaded, kept for
audit and handled by the transformation layer, where it can be tested.

## Data model

```mermaid
erDiagram
    fct_sales }o--|| dim_date : "date_day"
    fct_sales }o--|| dim_stores : "store_id"
    fct_sales }o--|| dim_products : "product_id"
    fct_sales }o--|| dim_customers : "customer_id"

    fct_sales {
        varchar transaction_id PK
        timestamp transaction_ts
        date date_day FK
        varchar store_id FK
        varchar product_id FK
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
    dim_customers {
        varchar customer_id PK
        varchar loyalty_tier
        date signup_date
        varchar city
        boolean is_guest
    }
```

The grain of `fct_sales` is **one row per transaction** (each POS transaction has one product
line). Analytics marts are built on top of the star schema:

| Mart | Grain | Used for |
| --- | --- | --- |
| `mart_daily_revenue` | day × store | KPIs, date and store filters, monthly trend |
| `mart_monthly_revenue` | month | month-over-month growth |
| `mart_store_performance` | store | store ranking, margin, average transaction value |
| `mart_product_performance` | product | top products, revenue rank |
| `mart_category_performance` | category | category share and margin |
| `mart_customer_behavior` | customer | frequency, spend, recency, segments |
| `mart_data_quality_summary` | quality measure | raw vs processed counts, quarantine reasons |

Lineage: `dbt docs generate && dbt docs serve` (or `make docs`) opens dbt's lineage graph for
every source, model, seed and test.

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
- **Quarantine**: invalid rows go to `quarantine_sales` with the reason and their original
  values, file and row number. Nothing is discarded silently.

Latest demo run (`python -m retailflow.pipeline`, initial then incremental release):
`dbt build` → `PASS=95 WARN=3 ERROR=0`. The 3 warnings are the source-level detection tests
reporting the injected duplicates and format variants, as intended. The data quality mart
matched the generator manifest exactly: 50,708 raw rows = 708 duplicates + 472 quarantined +
49,528 valid.

## Snowflake operations features

All of these are in [`snowflake/`](snowflake) and [`dbt/`](dbt); they are written for
Snowflake but have **not yet been executed on a live account**.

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
- **Idempotency**: checksum file ledger in `OPS` plus Snowflake's own 64-day load metadata;
  `fct_sales` is an incremental model with `MERGE` on `transaction_id`.
- **Query tagging**: every session sets a JSON `QUERY_TAG` (`component` = ingestion, dbt,
  dashboard, tests) so cost and runtime can be attributed.
- **Monitoring queries** ([05_monitoring_queries.sql](snowflake/05_monitoring_queries.sql)):
  ingestion runs, rejected files, `COPY_HISTORY`, failed dbt tests, slowest and failed
  queries, warehouse state, credits per day from `WAREHOUSE_METERING_HISTORY`, queueing,
  resource monitor usage.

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
python -m retailflow.pipeline          # loads only the 2 new files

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
   Snowsight worksheet as `ACCOUNTADMIN`.
3. Generate a key pair with `openssl` and attach the public key to `RETAILFLOW_SVC`.
4. `cp .env.example .env`, set `RETAILFLOW_MODE=snowflake`, `SNOWFLAKE_ACCOUNT` and
   `SNOWFLAKE_PRIVATE_KEY_PATH`.
5. `cd dbt && DBT_PROFILES_DIR=. DBT_TARGET=snowflake dbt debug`
6. `python -m retailflow.pipeline`, then `RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake`
   and `streamlit run dashboard/app.py`.

## Testing

```bash
pytest                                    # unit + local integration, Snowflake tests skip
pytest tests/unit                         # ~2 s
pytest tests/integration                  # ~30 s, full pipeline on DuckDB
RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake   # live account only
```

| Suite | What it covers | Status |
| --- | --- | --- |
| Unit (27 tests) | config and secret handling, generator determinism and injected-issue counts, file validation, dbt results parsing, Snowflake loader contract (SQL sequence and rollback against a fake connector, DDL matches the Python schema) | pass |
| Local integration (13 tests) | ingestion idempotency, rejected files, row reconciliation; full pipeline initial + incremental + re-run on DuckDB with dbt build, manifest reconciliation, late arrivals; each dashboard page renders | pass |
| dbt (98 nodes in `dbt build`) | 76 data tests, 2 unit tests, 19 models, 1 seed | 95 pass, 3 warn by design |
| Snowflake live (5 tests) | objects exist, warehouse settings, analyst cannot read `RAW`, stage `PUT`/read, `dbt debug` | **skipped: not yet run against an account** |

GitHub Actions ([ci.yml](.github/workflows/ci.yml)) runs ruff, the unit and integration
suites, and `dbt parse --target snowflake` (which compiles the Snowflake project without
connecting) on every push and pull request.

## Security

- No credentials are committed. `.env`, private keys (`*.p8`, `*.pem`) and the local DuckDB
  file are git-ignored; `dbt/profiles.yml` contains only `env_var()` lookups.
- The service user authenticates with a key pair; `TYPE = SERVICE` blocks passwords.
- Each component connects with its own role, so the dashboard cannot read raw data and the
  loader cannot change models.
- Config errors name the missing variable, never its value.
- CI never receives Snowflake credentials; live tests are opt-in and manual.

## Limitations

- **Not yet validated on Snowflake.** The Snowflake SQL, loader and dashboard queries follow
  the documentation but have only been tested locally (DuckDB) and against a fake connector.
- The data is synthetic. Its distributions are plausible, not realistic, so the business
  numbers on the dashboard mean nothing.
- One product per transaction keeps the model simple; real POS data has baskets with many
  lines (an order header + order line model).
- Customers and products are overwritten on each load (type 1); there is no history of
  changes (SCD type 2).
- Quarantined rows are not automatically reprocessed when the source is fixed; a corrected
  file has to be sent again.
- The pipeline is triggered manually; there is no scheduler or alerting channel.
- Demo mode uses DuckDB, which differs from Snowflake in places (for example `delete+insert`
  instead of `MERGE` for the incremental model). The differences are isolated in dbt macros.

## Future improvements

- Run and validate the Snowflake path on a trial account and add screenshots of the
  dashboard and query history.
- Schedule the pipeline (GitHub Actions cron or Snowflake tasks) and send alerts on failure.
- dbt snapshots for slowly changing customer and product attributes.
- Snowpipe or an external stage (S3) instead of `PUT` for continuous loading.
- Order header / order line model for multi-item baskets.
- Elementary or dbt artifacts tables for richer test history.
- Separate dev and prod databases with zero-copy clones for testing changes.

## Further documentation

- [docs/architecture.md](docs/architecture.md): design decisions and trade-offs
- [docs/snowflake-setup.md](docs/snowflake-setup.md): connecting a Snowflake trial account
- [docs/operations-runbook.md](docs/operations-runbook.md): what to do when something breaks
- [docs/interview-guide.md](docs/interview-guide.md): concepts and practice questions
