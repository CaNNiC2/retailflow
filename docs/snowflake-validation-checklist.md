# Snowflake live validation checklist

**Status: not run.** Everything Snowflake-specific in RetailFlow has been written against
Snowflake's documentation and tested locally (DuckDB demo mode, a fake connector for the SQL
the loader sends, and static checks of the SQL scripts). None of it has been executed on a
Snowflake account yet. This page is the run sheet for the first live run. Until a row below
says **Pass** with a date, treat that feature as unverified.

How to use it: work top to bottom on a trial account, fill in the *Result* column with what
you saw (Pass, Fail plus the error, or the number observed), and fix the code or the docs for
every Fail before calling the integration verified.

Budget: the whole sheet needs a few minutes of X-Small time, well under 1 credit. Nothing here
resizes the warehouse or enables a paid feature. Step 8 deliberately triggers nothing that
bills; the resource monitor (5 credits a month) stops the warehouse if something goes wrong.

## 0. Before you start

- [ ] Trial account created. Record the **edition** (Standard or Enterprise) shown in the
      account details or on the trial signup page. Time Travel beyond 1 day,
      multi-cluster warehouses and some ACCOUNT_USAGE views depend on it.
- [ ] Your own user has MFA turned on (Snowsight, profile menu).
- [ ] Key pair generated outside the repository as in
      [snowflake-setup.md](snowflake-setup.md#3-give-the-service-user-a-key-pair).
- [ ] `git status` shows no `.env`, `*.p8` or `*.pem` file (all are git-ignored).

## 1. Platform scripts

| # | Step | Expected | Result |
| --- | --- | --- | --- |
| 1.1 | Run `01_platform.sql` as ACCOUNTADMIN | Warehouse X-Small, auto-suspend 60, monitor attached, 6 schemas including `SNAPSHOTS` | |
| 1.2 | Run `02_raw_and_ops_objects.sql` | 4 RAW tables, 6 OPS tables, stage, file format | |
| 1.3 | Run `03_rbac.sql`, then set the service user's public key | `DESC USER RETAILFLOW_SVC` shows `TYPE = SERVICE` and an `RSA_PUBLIC_KEY_FP` | |
| 1.4 | Run each script a second time | No errors (all statements are idempotent) | |

## 2. Connection and authentication

| # | Step | Expected | Result |
| --- | --- | --- | --- |
| 2.1 | `DBT_TARGET=snowflake dbt debug` from `dbt/` | All checks passed | |
| 2.2 | `RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake` | 19 passed (5 checks plus the 14-case access matrix) | |
| 2.3 | Sign in as `RETAILFLOW_SVC` with a password in Snowsight | Refused (service users cannot use passwords) | |

## 3. Ingestion

| # | Step | Expected | Result |
| --- | --- | --- | --- |
| 3.1 | `python -m retailflow.generate --release initial` then `python -m retailflow.pipeline` | Exit 0; 14 files loaded; `OPS.PIPELINE_RUNS` has one SUCCESS row | |
| 3.2 | `python -m retailflow.generate --release incremental` then pipeline | 3 new files loaded (sales, late sales, product changes), 14 skipped | |
| 3.3 | Run the pipeline again with no new files | 0 loaded, all skipped (idempotent) | |
| 3.4 | `RETAILFLOW_FAULT=after_copy python -m retailflow.pipeline` with one new file | Run FAILED; `RAW.SALES` row count unchanged (COPY and ledger rolled back together) | |
| 3.5 | Rerun 3.4 without the fault | The file loads once; no duplicate rows | |
| 3.6 | Start two pipelines at the same time | One runs, the other exits with code 3 and a SKIPPED row | |
| 3.7 | `SELECT * FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(...))` from `05_monitoring_queries.sql` | One entry per loaded file, under its own batch folder | |

## 4. dbt on Snowflake

| # | Step | Expected | Result |
| --- | --- | --- | --- |
| 4.1 | dbt build inside the pipeline run | Same model and test counts as demo mode, 0 errors | |
| 4.2 | `MARTS.MART_DATA_QUALITY_SUMMARY` | Seed 42: 50,708 raw = 708 duplicates + 472 quarantined + 49,528 valid | |
| 4.3 | `FCT_SALES` incremental run (second pipeline run) | dbt log shows a MERGE, not a full rebuild | |
| 4.4 | `MARTS.DIM_PRODUCTS_HISTORY` | 550 rows, 500 with `is_current = true` (seed 42) | |
| 4.5 | `dbt snapshot` | `SNAPSHOTS.PRODUCTS_SNAPSHOT` created; second run after the product change adds rows | |
| 4.6 | `RETAILFLOW_ANALYST` reads a mart table created after script 03 ran | Allowed (future grants) | |
| 4.7 | `QUERY_TAG` on dbt queries in query history | `retailflow_dbt` | |

## 5. Snowflake features (scripts 06 to 10)

| # | Script | Expected | Result |
| --- | --- | --- | --- |
| 5.1 | `06_zero_copy_clone.sql` | Clone has the same count and revenue; deleting from it leaves the source unchanged | |
| 5.2 | `06`, query 3, a few hours later | Clone's `ACTIVE_BYTES` far below the source's | |
| 5.3 | `07_time_travel_recovery.sql` | Rows restored after the DELETE; UNDROP brings the table back | |
| 5.4 | `07`, optional retention of 2 days | Record whether it was allowed (Enterprise) or refused (Standard) | |
| 5.5 | `08_dev_prod_isolation.sql` | Developer reads and writes `RETAILFLOW_DEV`; the commented prod statements fail | |
| 5.6 | `08`: was `RAW.LANDING_STAGE` cloned? | Record yes or no; the script creates it if not | |
| 5.7 | `dbt build --target snowflake_dev` | Builds in `RETAILFLOW_DEV` only | |
| 5.8 | `09_performance_and_credits.sql` | Record seconds per component and credits per day; note which ACCOUNT_USAGE views needed ACCOUNTADMIN | |
| 5.9 | `10_access_validation.sql` | Every ALLOWED line succeeds, every DENIED line fails | |

## 6. Dashboard and operations

| # | Step | Expected | Result |
| --- | --- | --- | --- |
| 6.1 | `streamlit run dashboard/app.py` in Snowflake mode | Sidebar says Snowflake mode; every page loads as `RETAILFLOW_ANALYST` | |
| 6.2 | Pipeline Operations page | Pipeline runs, warehouse state, query performance, credits (may be empty for about 3 hours) | |
| 6.3 | Data quality page, quarantine sample | Loads as the analyst through dbt's grant on `INTERMEDIATE.QUARANTINE_SALES` (no other intermediate object is readable) | |
| 6.4 | `python -m retailflow.quarantine export` then `apply` with the transformer role | Corrections recorded in `OPS.QUARANTINE_CORRECTIONS` and published on the next run | |

## 7. GitHub Actions (only after everything above passes)

| # | Step | Expected | Result |
| --- | --- | --- | --- |
| 7.1 | Add the secrets and set `RETAILFLOW_SNOWFLAKE_ENABLED=true` as in "Secure authentication" below | Nothing secret visible in logs | |
| 7.2 | Run the pipeline workflow manually with mode `snowflake` | Green run, run-history table in the job summary | |
| 7.3 | Delete the variable again unless you want a daily live run | The next scheduled run uses demo mode; a manual `snowflake` run fails fast with a clear message | |

## 8. Cost check and clean-up

| # | Step | Expected | Result |
| --- | --- | --- | --- |
| 8.1 | `SHOW RESOURCE MONITORS LIKE 'RETAILFLOW_RM'` the next day | Used credits recorded here | |
| 8.2 | `99_teardown.sql` when finished | Database, dev clone, warehouse, roles, user and monitor gone | |

## Secure authentication

**Service user (pipeline, dbt, CI).** `RETAILFLOW_SVC` is `TYPE = SERVICE`, so it cannot use a
password at all; it signs in with an RSA key pair. The private key is encrypted with a
passphrase and stays on your machine (or in a CI secret). Only the public key is stored in
Snowflake.

**Human users.** Use your own user with MFA (Snowsight) or `authenticator: externalbrowser`
for tools. Never reuse the service user's key for interactive work. For development, grant
yourself `RETAILFLOW_DEVELOPER` and use the `snowflake_dev` dbt target with your own user.

**Local files.** Credentials live only in `.env` and the key file, both git-ignored. dbt reads
them through `env_var()`, so `dbt/profiles.yml` holds no secrets. Never paste a key, passphrase
or `.env` contents into an issue, a pull request, a chat or a log.

**GitHub Actions.** Store in *Settings → Secrets and variables → Actions*:

| Name | Kind | Value |
| --- | --- | --- |
| `SNOWFLAKE_ACCOUNT` | secret | account identifier, e.g. `MYORG-MYACCOUNT` |
| `SNOWFLAKE_USER` | secret | `RETAILFLOW_SVC` |
| `SNOWFLAKE_PRIVATE_KEY` | secret | full contents of the `.p8` file, including BEGIN/END lines |
| `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | secret | the key's passphrase |
| `RETAILFLOW_ALERT_WEBHOOK_URL` | secret, optional | Slack or Teams incoming webhook |
| `RETAILFLOW_SNOWFLAKE_ENABLED` | variable | `true` allows Snowflake runs, manual and scheduled (daily, a few seconds of X-Small time) |

The workflow writes the key to the runner's temp directory with permissions 600 and deletes it
at the end of the job. GitHub masks secret values in logs.

**Key rotation without downtime.** Snowflake keeps two public keys per user:

```sql
ALTER USER RETAILFLOW_SVC SET RSA_PUBLIC_KEY_2 = '<new public key>';
-- switch .env and the GitHub secret to the new private key, run the pipeline once, then:
ALTER USER RETAILFLOW_SVC UNSET RSA_PUBLIC_KEY;
```

**Optional hardening for a real deployment.** A network policy on the service user limited to
known IP ranges (GitHub-hosted runners have changing addresses, so this needs self-hosted
runners or a larger IP list), one service user per component instead of one user with three
roles, and a secrets manager instead of a local `.env`.
