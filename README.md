
# RetailFlow

![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-29B5E8?logo=snowflake&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-Core-FF694B?logo=dbt&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-Local%20Demo-FFF000?logo=duckdb&logoColor=black)
![Tests](https://img.shields.io/badge/Python%20Tests-110%20Passed-success)
![Release](https://img.shields.io/badge/Release-v1.0.0-blue)

An end-to-end retail data engineering and operations platform built with **Snowflake, dbt, Python and Streamlit**.

RetailFlow ingests raw point-of-sale data, applies automated validation and transformation rules, builds an analytical star schema, and provides operational monitoring and business intelligence through an interactive dashboard.

The system focuses on reliable ingestion, incremental processing, data quality, historical tracking, secure warehouse access and cost-efficient operations.

> **Validation status:** Core integration successfully validated against a live Snowflake account on December 7, 2026. A fully functional DuckDB execution mode is also available for local development and demonstration.

## Key Results

| Metric | Result |
| --- | ---: |
| Retail stores | 25 |
| Products | 500 |
| Customers in generated dataset | 5,000 |
| Source files ingested | 17 |
| Total source rows ingested | 56,283 |
| Raw sales records | 50,708 |
| Valid unique transactions | 49,528 |
| Duplicate sales records | 708 |
| Quarantined transactions | 472 |
| Historical product versions | 550 |
| dbt models | 23 |
| Local Python tests passed | 91 |
| Live Snowflake tests passed | 19 |
| RBAC access checks | 14/14 |
| Local failure and recovery scenarios | 9/9 |
| Live pipeline executions | 3/3 successful |

All three live pipeline executions completed successfully. Final data reconciliation matched the local DuckDB results exactly, and rerunning the pipeline with unchanged input loaded no additional files or records.

## Contents

- [Dashboard](#dashboard)
- [Business Problem](#business-problem)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Warehouse Design](#warehouse-design)
- [Data Model](#data-model)
- [Ingestion and Transformation](#ingestion-and-transformation)
- [Data Quality](#data-quality)
- [Snowflake Operations](#snowflake-operations)
- [Orchestration and Reliability](#orchestration-and-reliability)
- [Live Snowflake Validation](#live-snowflake-validation)
- [Getting Started](#getting-started)
- [Running on Snowflake](#running-on-snowflake)
- [Testing](#testing)
- [Security](#security)
- [Project Structure](#project-structure)
- [Limitations and Future Improvements](#limitations-and-future-improvements)
- [Documentation](#documentation)

## Dashboard

The Streamlit dashboard provides five analytical and operational views. All displayed metrics are derived from warehouse data.

The following screenshots were captured using the live Snowflake integration on December 7, 2026.

### Business Overview

Revenue, gross profit, margins, transaction volume, monthly trends, store performance and product analytics.

![Business Overview](docs/screenshots/01-business-overview.png)

### Data Quality

Raw-to-processed reconciliation, duplicate detection, quarantine analysis, validation results and batch-level quality monitoring.

![Data Quality](docs/screenshots/02-data-quality.png)

### Pipeline Operations

Pipeline execution history, ingestion activity, dbt performance, warehouse monitoring, query execution statistics and credit consumption.

![Pipeline Operations](docs/screenshots/03-pipeline-operations.png)

### Product History

Slowly Changing Dimension Type 2 product tracking, historical pricing, category changes and time-aware product costs.

![Product History](docs/screenshots/04-product-history.png)

### Data Lineage

Model dependencies and transformation lineage generated from the dbt manifest.

![Data Lineage](docs/screenshots/05-lineage.png)

Account-level metrics such as Snowflake credit consumption and query history are available only in Snowflake mode. These values are not simulated in local demo mode.

## Business Problem

Retail organisations receive point-of-sale extracts from multiple stores and source systems. These files may contain duplicate transactions, inconsistent formatting, invalid values, missing references and late-arriving records.

Without reliable ingestion and validation, these issues can lead to inaccurate financial reporting, duplicated revenue and inconsistent historical analysis.

RetailFlow addresses these challenges through:

- Idempotent file ingestion and transaction deduplication.
- Automated cleaning, validation and quarantine handling.
- Incremental warehouse transformations.
- Historical product tracking.
- Reconciled financial and operational reporting.
- Pipeline execution monitoring and failure recovery.
- Secure access and controlled warehouse consumption.

The project uses a deterministic synthetic dataset representing 25 retail stores, 500 products, 5,000 customers and 12 months of sales activity.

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

A single pipeline entry point coordinates ingestion, source freshness checks, dbt transformations, automated testing and operational result tracking.

```bash
python -m retailflow.pipeline
```

The platform supports two execution modes:

| Mode | Warehouse | Purpose |
| --- | --- | --- |
| Snowflake | Snowflake cloud warehouse | Cloud ingestion, transformation, RBAC and operational monitoring |
| Demo | DuckDB | Local development, testing and reproducible demonstrations |

Both modes share the same core pipeline and transformation architecture.

For architectural decisions and implementation trade-offs, see [Architecture Documentation](docs/architecture.md).

## Technology Stack

| Component | Technology |
| --- | --- |
| Data warehouse | Snowflake |
| Local analytical database | DuckDB |
| Programming language | Python 3.13 |
| Data ingestion | Snowflake Python Connector 5.2.0 |
| Data transformation | dbt Core 1.12.8 |
| Snowflake adapter | dbt-snowflake 1.12.6 |
| DuckDB adapter | dbt-duckdb 1.11.1 |
| Query language | SQL |
| Dashboard | Streamlit 1.68.0 |
| Visualisation | Altair 6.3.0 |
| Automated testing | pytest, dbt data tests, dbt unit tests |
| CI and scheduling | GitHub Actions |
| Code quality | Ruff, actionlint |
| Authentication | RSA key-pair authentication |

## Warehouse Design

RetailFlow uses six warehouse schemas with clearly separated responsibilities.

| Schema | Materialisation | Responsibility |
| --- | --- | --- |
| `RAW` | Append-only tables | Original source records and ingestion metadata |
| `STAGING` | Views | Standardisation, cleaning and type conversion |
| `INTERMEDIATE` | Views and tables | Deduplication, validation and quarantine |
| `MARTS` | Tables and incremental models | Dimensional models and analytical aggregates |
| `SNAPSHOTS` | dbt snapshot tables | Observed product master history |
| `OPS` | Operational tables | Pipeline execution, file tracking, locks, dbt results and correction audits |

Raw source fields are stored as `VARCHAR`, preserving original values and allowing malformed records to be handled explicitly during transformation.

Ingestion metadata includes:

- `_batch_id`
- `_source_file`
- `_source_row`
- `_loaded_at`

This provides traceability from analytical records back to their original source files.

## Data Model

RetailFlow implements a dimensional star schema centred around `fct_sales`.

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
        varchar product_version_key FK
        varchar customer_id FK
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
        boolean had_duplicates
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
        varchar product_id FK
        integer version_number
        varchar category
        decimal list_price
        decimal unit_cost
        date valid_from
        date valid_to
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

The fact table uses one row per transaction, with each synthetic transaction containing one product line.

### Historical Product Tracking

Product history is managed through two complementary mechanisms:

- **SCD Type 1:** Current product attributes in `dim_products`.
- **SCD Type 2:** Historical versions with effective validity ranges in `dim_products_history`.
- **dbt snapshots:** Observed changes to the product master between pipeline executions.

Each sales transaction references the product version applicable on its transaction date, preserving historically accurate category, pricing and cost information.

The validated dataset contains 500 products and 550 historical versions, including 50 updated products and 14 category changes.

### Analytical Marts

| Model | Grain | Purpose |
| --- | --- | --- |
| `mart_daily_revenue` | Day and store | Daily KPIs and revenue trends |
| `mart_monthly_revenue` | Month | Monthly revenue and growth |
| `mart_store_performance` | Store | Revenue, margin and store rankings |
| `mart_product_performance` | Product | Product performance and rankings |
| `mart_category_performance` | Category | Category contribution and margins |
| `mart_customer_behavior` | Customer | Spending, frequency and segmentation |
| `mart_data_quality_summary` | Quality measure | Data reconciliation and validation |
| `mart_quarantine_corrections` | Correction | Audited data remediation |

## Ingestion and Transformation

### File Ingestion

The Python ingestion layer validates incoming CSV files before loading them into the warehouse.

Validation includes:

- Expected headers and column structure.
- File encoding.
- Empty and malformed file detection.
- Row-level column count checks.
- SHA-256 file checksum calculation.

In Snowflake mode, validated files are uploaded to an internal stage using `PUT` and loaded into raw tables using `COPY INTO`.

The operational file ledger records successfully processed files and prevents duplicate ingestion.

The raw load and file ledger update are executed within the same transaction. Ingestion attempts use separate staging paths to support safe retries.

### Incremental Processing

The initial dataset contains January through November sales and the associated master data.

The incremental release introduces:

- December transactions.
- Late-arriving November transactions.
- Updated product records.

The incremental fact model uses transaction identifiers and ingestion timestamps to process new and updated records. Snowflake uses `MERGE`, while DuckDB uses an adapter-specific incremental strategy.

A repeated pipeline execution with identical input skips previously ingested files.

### Transformation

dbt manages the SQL transformation layer, including:

- Type conversion and standardisation.
- Transaction deduplication.
- Referential validation.
- Business rule enforcement.
- Quarantine handling.
- Dimensional modelling.
- Historical product version assignment.
- Analytical aggregation.
- Automated data quality testing.

## Data Quality

The synthetic data generator introduces controlled data quality issues using a deterministic random seed.

| Data Quality Issue | Count | Handling |
| --- | ---: | --- |
| Duplicate sales records | 708 | Deduplicated by transaction ID |
| Invalid quantities | 196 | Quarantined |
| Unknown product references | 176 | Quarantined |
| Invalid unit prices | 100 | Quarantined |
| Inconsistent formatting | 2,450 | Standardised in staging |
| Late-arriving transactions | 923 | Processed incrementally |
| Guest checkout records | 1,006 | Assigned to a guest customer |

### Reconciliation

The final warehouse results reconcile exactly:

```text
50,708 raw sales records
   - 708 duplicate records
   - 472 quarantined records
-----------------------------
  49,528 valid transactions
```

### Validation Strategy

The pipeline applies validation at multiple stages:

| Layer | Validation |
| --- | --- |
| File ingestion | File structure, encoding and row consistency |
| Raw sources | Duplicate and unexpected-value detection |
| Staging | Type conversion and standardisation |
| Intermediate | Business rules and referential validation |
| Marts | Uniqueness, relationships and financial reconciliation |
| Freshness | Source freshness thresholds |
| Batch quality | Invalid-record ratio thresholds |

Financial reconciliation checks include:

- Net revenue equals gross amount minus discounts.
- Gross profit equals net revenue minus cost.
- Analytical aggregates reconcile with the fact table.
- Raw records reconcile with valid, duplicate and quarantined records.

A batch quality gate prevents publication when a file containing at least 50 records exceeds a 5% invalid-record threshold.

Invalid records retain their original values, source file, row number and quarantine reason. An audited correction workflow allows operators to export, correct and re-deliver records without creating duplicate transactions.

## Snowflake Operations

### Warehouse and Cost Management

| Configuration | Value |
| --- | --- |
| Warehouse | `RETAILFLOW_WH` |
| Warehouse size | X-Small |
| Auto-suspend | 60 seconds |
| Auto-resume | Enabled |
| Statement timeout | 1,800 seconds |
| Resource monitor | `RETAILFLOW_RM` |
| Monthly credit quota | 5 credits |
| Notification threshold | 75% |
| Suspend threshold | 90% |
| Immediate suspension | 100% |

The resource monitor controls consumption associated with the monitored warehouse. It is not intended as an absolute account-wide spending cap.

Warehouse state, query performance and credit usage are exposed through the operational dashboard.

### Role-Based Access Control

The warehouse separates component responsibilities through three dedicated roles.

| Role | Responsibility |
| --- | --- |
| `RETAILFLOW_LOADER` | Raw ingestion, stage access and designated operational tables |
| `RETAILFLOW_TRANSFORMER` | Transformation execution, model creation and designated operational writes |
| `RETAILFLOW_ANALYST` | Read-only analytics, authorised quarantine access and monitoring |

The pipeline uses a dedicated Snowflake service user:

```text
RETAILFLOW_SVC
```

Authentication uses an encrypted RSA private key. Automatic secondary role activation is disabled to enforce the intended component-level access boundaries.

The live automated access matrix verifies 14 permitted and denied access scenarios.

### Operational Monitoring

Operational metadata provides visibility into:

- Pipeline execution status and duration.
- Successful and rejected file ingestion.
- dbt model and test execution results.
- Failed queries and query execution performance.
- Warehouse configuration and state.
- Resource monitor usage.
- Credit consumption.
- Audited quarantine corrections.

Query tags identify pipeline components and support operational analysis.

### Additional Snowflake Demonstrations

The repository includes SQL scripts for additional Snowflake operational capabilities:

| Capability | Script | Validation Status |
| --- | --- | --- |
| Zero-copy cloning | [06_zero_copy_clone.sql](snowflake/06_zero_copy_clone.sql) | Documented, not live-tested |
| Time Travel and recovery | [07_time_travel_recovery.sql](snowflake/07_time_travel_recovery.sql) | Documented, not live-tested |
| Development isolation | [08_dev_prod_isolation.sql](snowflake/08_dev_prod_isolation.sql) | Documented, not live-tested |
| Performance and credit analysis | [09_performance_and_credits.sql](snowflake/09_performance_and_credits.sql) | Monitoring verified; standalone script not run |
| Access validation | [10_access_validation.sql](snowflake/10_access_validation.sql) | Automated 14-case access matrix passed |

See the [Snowflake Validation Checklist](docs/snowflake-validation-checklist.md) for detailed verification results.

## Orchestration and Reliability

The pipeline is coordinated through a single Python entry point and supports scheduled or manual execution through GitHub Actions.

### Pipeline Execution

```mermaid
flowchart TD
    A[Acquire pipeline lock] --> B[Validate and ingest files]
    B --> C[Run source freshness checks]
    C --> D[Execute dbt build]
    D --> E[Store execution and test results]
    E --> F[Release pipeline lock]
    B -. Failure .-> G[Record failure and notify]
    C -. Failure .-> G
    D -. Failure .-> G
    G --> F
```

### Reliability Features

- Lease-based pipeline locking.
- GitHub Actions concurrency control.
- Transient connection and ingestion retries.
- Conditional dbt retry execution.
- File-level idempotency.
- Run and failure tracking.
- Slack or Microsoft Teams webhook notifications.
- Batch-level quality gates.
- Audited data correction workflows.

The scheduled GitHub Actions workflow defaults to demo mode. Snowflake execution requires explicit configuration and authentication secrets.

### Failure and Recovery Scenarios

Nine failure and recovery scenarios have been validated in the local DuckDB environment:

1. Duplicate file delivery.
2. Malformed file delivery.
3. Interrupted ingestion.
4. Failed dbt execution.
5. Late-arriving transactions.
6. Failed batch quality gate.
7. Incorrect record resubmission.
8. Concurrent pipeline execution.
9. Safe pipeline rerun.

All nine scenarios passed.

Detailed recovery procedures are available in the [Operations Runbook](docs/operations-runbook.md) and [Failure Scenarios](docs/failure-scenarios.md).

## Live Snowflake Validation

The core integration was validated on December 7, 2026, using a live Snowflake trial account.

### Pipeline Execution Results

| Execution | Files Loaded | Files Skipped | Rows Loaded | Duration |
| --- | ---: | ---: | ---: | ---: |
| Initial ingestion | 14 | 0 | 50,964 | 99.67 s |
| Incremental ingestion | 3 | 14 | 5,319 | 64.39 s |
| Unchanged-input rerun | 0 | 17 | 0 | 55.79 s |

All three executions completed successfully.

### dbt Build Results

Each live pipeline execution completed a dbt build containing:

| Node Type | Count |
| --- | ---: |
| Models | 23 |
| Data tests | 96 |
| Unit tests | 3 |
| Seeds | 1 |
| Snapshots | 1 |
| Total | 124 |

```text
PASS=121 WARN=3 ERROR=0
```

The three expected warnings correspond to intentionally injected source-level data quality issues.

### Verified Capabilities

- Snowflake warehouse and schema provisioning.
- RSA key-pair authentication.
- Internal stage file operations.
- Initial and incremental ingestion.
- File-level idempotency.
- dbt transformations and source freshness checks.
- Data reconciliation.
- Historical product tracking and snapshots.
- Role-based access control.
- Warehouse configuration and resource monitoring.
- Query tagging and performance monitoring.
- All five Streamlit dashboard pages.

The final live Python test execution completed with 19 passing tests and no warnings.

Additional validation details are available in the [Live Snowflake Validation Checklist](docs/snowflake-validation-checklist.md).

## Getting Started

The local demo mode requires no Snowflake account or external cloud services.

### Prerequisites

- Python 3.13
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/CaNNiC2/retailflow.git
cd retailflow
```

### 2. Create a Virtual Environment

Linux or macOS:

```bash
python -m venv .venv
source .venv/bin/activate
```

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
python -m pip install -r requirements-dev.txt
```

### 4. Generate and Process the Initial Dataset

```bash
python -m retailflow.generate --release initial
python -m retailflow.pipeline
```

### 5. Process the Incremental Dataset

```bash
python -m retailflow.generate --release incremental
python -m retailflow.pipeline
```

### 6. Verify Idempotent Ingestion

```bash
python -m retailflow.pipeline
```

Previously processed files are skipped, and no additional source records are ingested.

### 7. Launch the Dashboard

```bash
streamlit run dashboard/app.py
```

Open the following address:

```text
http://localhost:8501
```

The dashboard operates in DuckDB demo mode by default when no Snowflake configuration is provided.

### Additional Commands

```bash
# View recent pipeline runs
python -m retailflow.run_tracking --last 10

# Execute local failure and recovery scenarios
python -m retailflow.scenarios

# Run automated tests
python -m pytest

# Run code quality checks
python -m ruff check .
```

## Running on Snowflake

For the complete configuration process, see the [Snowflake Setup Guide](docs/snowflake-setup.md).

### 1. Provision Warehouse Infrastructure

Execute the following scripts in Snowsight using an appropriately privileged account:

```text
snowflake/01_platform.sql
snowflake/02_raw_and_ops_objects.sql
snowflake/03_rbac.sql
```

These scripts configure the warehouse, database schemas, raw and operational objects, resource monitor, service user and access roles.

### 2. Configure Authentication

Generate an encrypted RSA key pair and register the public key with the `RETAILFLOW_SVC` service user.

Keep the private key outside the repository.

### 3. Configure Environment Variables

Copy `.env.example` to `.env`.

Configure the Snowflake connection using the environment variables documented in the setup guide, including:

```dotenv
RETAILFLOW_MODE=snowflake

SNOWFLAKE_ACCOUNT=YOUR_ACCOUNT_IDENTIFIER
SNOWFLAKE_USER=RETAILFLOW_SVC
SNOWFLAKE_WAREHOUSE=RETAILFLOW_WH
SNOWFLAKE_DATABASE=RETAILFLOW

SNOWFLAKE_PRIVATE_KEY_PATH=/path/to/private_key.p8
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=YOUR_PASSPHRASE
```

Do not commit the `.env` file or private key.

### 4. Validate the Connection

From the repository root:

```bash
python -c "from dotenv import load_dotenv; import subprocess; load_dotenv(); raise SystemExit(subprocess.call(['dbt', 'debug', '--project-dir', 'dbt', '--profiles-dir', 'dbt', '--target', 'snowflake']))"
```

### 5. Execute the Pipeline

For a fresh dataset:

```bash
python -m retailflow.generate --release initial
python -m retailflow.pipeline

python -m retailflow.generate --release incremental
python -m retailflow.pipeline
```

### 6. Launch the Snowflake Dashboard

```bash
streamlit run dashboard/app.py
```

The dashboard sidebar displays the active Snowflake execution mode and warehouse.

## Testing

RetailFlow includes Python unit tests, integration tests, dbt tests, failure recovery scenarios and opt-in live Snowflake tests.

| Test Suite | Result |
| --- | --- |
| Python unit tests | 64 passed |
| Local integration tests | 27 passed |
| Live Snowflake tests | 19 passed |
| RBAC access matrix | 14/14 passed |
| Local failure scenarios | 9/9 passed |
| dbt build | 121 successful nodes, 3 expected warnings, 0 errors |

The 14 RBAC checks are included in the 19 live Snowflake tests.

### Local Tests

```bash
python -m pytest
```

Live Snowflake tests are skipped by default.

Run specific local suites:

```bash
python -m pytest tests/unit
python -m pytest tests/integration
```

### Live Snowflake Tests

These tests require a configured Snowflake account and deployed warehouse infrastructure.

Linux or macOS:

```bash
RETAILFLOW_SNOWFLAKE_TESTS=1 python -m pytest -m snowflake
```

Windows PowerShell:

```powershell
$env:RETAILFLOW_SNOWFLAKE_TESTS="1"
python -m pytest -m snowflake
Remove-Item Env:RETAILFLOW_SNOWFLAKE_TESTS
```

### dbt Documentation

From the `dbt` directory, with the appropriate profile configuration:

```bash
dbt docs generate
dbt docs serve
```

### Continuous Integration

GitHub Actions performs automated code quality checks, unit tests, local integration tests and Snowflake-target dbt parsing.

Live Snowflake tests remain opt-in and require explicit account configuration.

## Security

Security controls include:

- RSA key-pair authentication for the Snowflake service user.
- Encrypted private keys.
- Dedicated component roles with scoped permissions.
- Disabled automatic secondary role activation.
- Environment-based credential configuration.
- Git exclusions for credentials, private keys and generated databases.
- Explicit opt-in for cloud execution through GitHub Actions.

The Git history was scanned using Gitleaks before release, with no secrets detected.

Snowflake credentials are not required for local demonstration or standard CI execution.

For a production deployment, further hardening could include network policies, independently scoped service identities and a dedicated secrets manager.

## Project Structure

```text
retailflow/
├── .github/
│   └── workflows/       # CI and scheduled pipeline workflows
├── dashboard/           # Streamlit analytics and operational monitoring
├── dbt/                 # SQL models, tests, seeds, macros and snapshots
├── docs/                # Architecture, setup and operational documentation
│   └── screenshots/     # Live Snowflake dashboard screenshots
├── retailflow/          # Python ingestion, orchestration and configuration
├── snowflake/           # Warehouse provisioning and operational SQL
├── tests/               # Unit, integration and live Snowflake tests
├── .env.example         # Environment configuration template
├── requirements.txt     # Application dependencies
├── requirements-dev.txt # Development and testing dependencies
└── README.md
```

## Limitations and Future Improvements

The project uses synthetic retail data for reproducible validation. The resulting business metrics are illustrative and do not represent an actual retail organisation.

Current limitations include:

- Each transaction represents a single product line.
- Customer dimensions use SCD Type 1 rather than historical version tracking.
- Quarantine corrections require operator intervention.
- Failure recovery scenarios have been validated locally rather than against live Snowflake.
- Time Travel, zero-copy cloning and development isolation demonstrations remain unverified on the live account.
- Snowflake-mode scheduled GitHub Actions execution has not been validated.
- The unchanged-input rerun prevents duplicate ingestion, but additional fact-model processing may still occur.

Potential improvements include:

- Further incremental transformation optimisation.
- Live Snowflake failure and recovery testing.
- Per-branch development environments using zero-copy cloning.
- dbt slim CI with state-based model selection.
- Multi-item order modelling.
- Historical customer dimensions.
- Extended operational alerting and observability.

## Documentation

| Document | Description |
| --- | --- |
| [Architecture](docs/architecture.md) | Technical design decisions and implementation trade-offs |
| [Snowflake Setup](docs/snowflake-setup.md) | Warehouse configuration and authentication |
| [Operations Runbook](docs/operations-runbook.md) | Operational procedures and troubleshooting |
| [Failure Scenarios](docs/failure-scenarios.md) | Failure simulation and recovery results |
| [Validation Checklist](docs/snowflake-validation-checklist.md) | Verified and outstanding Snowflake operational checks |
| [Dashboard Screenshots](docs/screenshots/) | Live warehouse analytics and monitoring |

---

**RetailFlow** — Reliable retail data ingestion, transformation, analytics and warehouse operations.
