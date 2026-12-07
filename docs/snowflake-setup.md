# Connecting RetailFlow to Snowflake

This guide takes a fresh Snowflake trial account to a full RetailFlow run. It needs about
30 minutes and only a few minutes of X-Small compute (well under 1 credit). No credentials
ever go into the repository: they live in your local `.env` file and a private key file, both
git-ignored.

> The Snowflake path has been written and contract-tested but not yet executed against a live
> account. If a step fails, the error and the fix belong in this guide; please note them.

## 1. Create a trial account

1. Sign up at https://signup.snowflake.com (30-day trial with free credits).
2. Choose **Enterprise** edition and any cloud and region close to you.
3. Activate the account from the email and sign in to Snowsight. Your first user has the
   `ACCOUNTADMIN` role.
4. Verify your email address in Snowsight (profile menu) so resource monitor notifications
   can reach you.
5. Find your **account identifier**: in Snowsight open the account menu (bottom left) →
   *Connect a tool to Snowflake* / *View account details*. It looks like `MYORG-MYACCOUNT`.

## 2. Create the platform objects

Open a new SQL worksheet in Snowsight, make sure the role is `ACCOUNTADMIN`, and run these files
in order (paste the file, then *Run all*). Each script switches to the narrowest admin role it
needs and is safe to re-run.

| Script | Creates |
| --- | --- |
| `snowflake/01_platform.sql` | `RETAILFLOW_WH` (X-Small, auto-suspend 60 s), resource monitor `RETAILFLOW_RM`, database `RETAILFLOW`, schemas `RAW`, `STAGING`, `INTERMEDIATE`, `MARTS`, `SNAPSHOTS`, `OPS` |
| `snowflake/02_raw_and_ops_objects.sql` | file format `RAW.CSV_FORMAT`, internal stage `RAW.LANDING_STAGE`, raw tables, `OPS` tables |
| `snowflake/03_rbac.sql` | roles `RETAILFLOW_LOADER`, `RETAILFLOW_TRANSFORMER`, `RETAILFLOW_ANALYST`, their grants, and the service user `RETAILFLOW_SVC` |

Scripts `04` and `05` are walkthroughs and monitoring queries. Scripts `06` to `10` are
feature demos to run after the pipeline has loaded data: zero-copy cloning, Time Travel
recovery, a dev database isolated from prod, performance and credit analysis, and a
least-privilege check. Each one states the edition, role and cost it needs at the top.

Check the result:

```sql
SHOW WAREHOUSES LIKE 'RETAILFLOW_WH';
SHOW RESOURCE MONITORS LIKE 'RETAILFLOW_RM';
SHOW SCHEMAS IN DATABASE RETAILFLOW;
SHOW GRANTS TO ROLE RETAILFLOW_ANALYST;
```

## 3. Give the service user a key pair

`RETAILFLOW_SVC` is created with `TYPE = SERVICE`, which cannot sign in with a password. It
authenticates with an RSA key pair instead. On your machine, outside the repository folder:

```bash
mkdir -p ~/.snowflake && cd ~/.snowflake
# Private key, encrypted with a passphrase you choose
openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 aes256 -inform PEM -out retailflow_rsa_key.p8
# Public key
openssl rsa -in retailflow_rsa_key.p8 -pubout -out retailflow_rsa_key.pub
chmod 600 retailflow_rsa_key.p8
# Print the public key body without the BEGIN/END lines
grep -v "PUBLIC KEY" retailflow_rsa_key.pub | tr -d '\n'; echo
```

Back in Snowsight, as `ACCOUNTADMIN` (or `USERADMIN`), paste that output:

```sql
ALTER USER RETAILFLOW_SVC SET RSA_PUBLIC_KEY = 'MIIBIjANBgkq...';
DESC USER RETAILFLOW_SVC;   -- RSA_PUBLIC_KEY_FP should now show a SHA256 fingerprint
```

The private key file never leaves your machine and is never committed (`*.p8` is in
`.gitignore`).

## 4. Configure the project

```bash
cp .env.example .env
```

Edit `.env`:

```dotenv
RETAILFLOW_MODE=snowflake
SNOWFLAKE_ACCOUNT=MYORG-MYACCOUNT
SNOWFLAKE_USER=RETAILFLOW_SVC
SNOWFLAKE_PRIVATE_KEY_PATH=/home/you/.snowflake/retailflow_rsa_key.p8
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=the passphrase you chose
SNOWFLAKE_WAREHOUSE=RETAILFLOW_WH
SNOWFLAKE_DATABASE=RETAILFLOW
```

The Python code reads `.env` automatically. dbt reads the same variables through
`env_var()` in `dbt/profiles.yml`, so export them into your shell before running dbt directly:

```bash
set -a && source .env && set +a
```

## 5. Check the connection

```bash
cd dbt
DBT_PROFILES_DIR=. DBT_TARGET=snowflake dbt debug     # expect "All checks passed!"
cd ..
```

## 6. Run the pipeline

```bash
python -m retailflow.generate --release initial
python -m retailflow.pipeline          # prints "running in SNOWFLAKE mode"

python -m retailflow.generate --release incremental
python -m retailflow.pipeline          # loads only the 3 new files
python -m retailflow.pipeline          # loads nothing: idempotency check
```

If you already generated data in demo mode, the same files are reused; the Snowflake ledger is
separate from the demo one, so they are all loaded once.

## 7. Verify in Snowflake

Run the queries in `snowflake/05_monitoring_queries.sql` as `RETAILFLOW_ANALYST`. In
particular:

```sql
USE ROLE RETAILFLOW_ANALYST;
USE WAREHOUSE RETAILFLOW_WH;
SELECT * FROM RETAILFLOW.OPS.INGESTION_RUNS ORDER BY started_at DESC;
SELECT check_group, measure, record_count FROM RETAILFLOW.MARTS.MART_DATA_QUALITY_SUMMARY;
```

The data quality numbers should match `data/manifest.json` (with seed 42: 50,708 raw rows,
708 duplicates, 472 quarantined, 49,528 valid).

Then run the live tests and the dashboard:

```bash
RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake
streamlit run dashboard/app.py        # sidebar shows "Snowflake mode"
```

`ACCOUNT_USAGE` views (credits per day) can lag by up to about 3 hours, so the credits chart
may be empty right after the first run.

## What to validate on the first real run

Nothing Snowflake-specific has run on a live account yet. The step-by-step run sheet, with
expected results and a column to record what you saw, is
[snowflake-validation-checklist.md](snowflake-validation-checklist.md). It also covers secure
authentication for humans, the service user and GitHub Actions.

## Troubleshooting

| Symptom | Likely cause |
| --- | --- |
| `JWT token is invalid` | Public key not set on the user, wrong key, or wrong account identifier |
| `Missing Snowflake settings: ...` | Variable missing in `.env` (the message names it) |
| `Object does not exist or not authorized` | Script 03 not run, or the object was created after the grants and no future grant covers it |
| `No active warehouse selected` | `SNOWFLAKE_WAREHOUSE` not set, or the role lacks `USAGE` on it |
| dbt says `env_var ... not provided` | `.env` not exported into the shell (`set -a && source .env && set +a`) |
| Warehouse suspended and will not resume | Resource monitor quota reached; check `SHOW RESOURCE MONITORS` |

## Cleaning up

`snowflake/99_teardown.sql` drops everything RetailFlow created (warehouse, database, roles,
user, resource monitor). Run it as `ACCOUNTADMIN` when you no longer need the project.
