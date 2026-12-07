# Failure scenarios and recovery

What happens when things go wrong, how the pipeline is built to cope, and proof that it does.
Every scenario below is a drill in [`retailflow/scenarios.py`](../retailflow/scenarios.py): it
breaks something on purpose, runs the real pipeline (real ingestion, real dbt project, real
quarantine tool, nothing mocked), checks the outcome, recovers the way the
[operations runbook](operations-runbook.md) says, and checks again. The same drills run as
integration tests (`tests/integration/test_failure_drills.py`).

```bash
python -m retailflow.scenarios                    # all nine, report to stdout
python -m retailflow.scenarios failed_dbt         # one drill
```

Drills run in demo mode (DuckDB) on their own throwaway database, so they say nothing yet
about Snowflake itself; the Snowflake-specific parts (transactions, `COPY INTO` load metadata,
`MERGE`) are on the [live validation checklist](snowflake-validation-checklist.md).

## Scenarios and the design that handles them

| Scenario | What could go wrong | What prevents it |
| --- | --- | --- |
| Duplicate file | The same sales counted twice | Files are identified by SHA-256 of their content; a known checksum is skipped whatever the file is called |
| Malformed file | A broken export blocks the good files, or loads half | Structural validation before loading; the file is `REJECTED` with the reason, other files carry on (`PARTIAL`); the same bad content is not retried or re-alerted |
| Interrupted ingestion | Rows in `RAW` but the ledger says not loaded, so a retry loads them twice | `COPY INTO` and the ledger update are one transaction; on Snowflake each attempt also stages to its own folder, so `COPY`'s load metadata never hides a retry |
| Failed dbt build | Half-published marts | `dbt build` runs tests after each model and skips everything downstream of a failure; the marts keep the last good state; one automatic `dbt retry` for transient errors |
| Late-arriving data | Old transactions missed by an incremental model | `fct_sales` selects on load time (`_loaded_at`) with a 72-hour lookback, not on transaction date |
| Failed data quality | A broken file quietly moves revenue into quarantine | Batch gate: a file with more than 5 % invalid rows fails the build before `fct_sales` |
| Invalid resend | A transaction both in the fact and in quarantine | Latest delivery wins; a post-hook removes the older valid row when the newest copy is invalid; the correction tool brings it back |
| Concurrent runs | Two runs load the same file or interleave dbt builds | Lease lock in `OPS.PIPELINE_LOCK` (plus a GitHub Actions concurrency group); the second run exits 3 and is recorded as `SKIPPED` |
| Safe rerun | A rerun changes the numbers | Idempotent end to end: checksum ledger, `MERGE`/delete+insert on `transaction_id`, deterministic models |

Recovery after a fix is always the same command, `python -m retailflow.pipeline`; nothing has
to be cleaned up by hand first.

## Latest results

Run on 7 December 2026 in demo mode (DuckDB), `python -m retailflow.scenarios`, 3 min 21 s
wall time on the development container. Output copied unchanged:

### duplicate_file: PASS (12.8s)

A file already loaded is delivered again under a new name.

- [x] pipeline succeeds
- [x] no file loaded (same checksum as an already-loaded file)
- [x] fct_sales count and revenue unchanged

### malformed_file: PASS (37.2s)

A file with a broken row arrives next to good data.

- [x] pipeline finishes as PARTIAL (good file loaded)
- [x] bad file recorded as REJECTED with the reason
- [x] good file in the same delivery was published
- [x] next run succeeds: the known bad file is skipped, not re-alerted
- [x] corrected file (new content) is loaded and published

### interrupted_ingestion: PASS (12.4s)

The load crashes after COPY, before the file ledger is updated (simulated).

- [x] pipeline FAILED at the ingestion step
- [x] transaction rolled back: no partial rows in RAW
- [x] file ledger says FAILED, so the file will be retried
- [x] rerun loads the file once
- [x] RAW holds each row exactly once

### failed_dbt: PASS (28.7s)

fct_sales fails during dbt build (simulated with a dbt var).

- [x] pipeline FAILED at dbt_build and names the model
- [x] marts keep the last good state (nothing half-published)
- [x] rerun without the fault publishes the waiting rows
- [x] books balance after recovery

### late_arriving: PASS (12.6s)

March transactions arrive months late, in a new file.

- [x] pipeline succeeds
- [x] late rows land in their original month (March)
- [x] March revenue in the monthly mart grows by exactly their revenue

### failed_dq: PASS (23.4s)

Half of a 60-row file has quantity 0. The batch quality gate must stop publishing.

- [x] pipeline FAILED at dbt_build on the invalid-rate gate
- [x] nothing from the batch was published, valid rows included
- [x] corrections written as a normal landing file
- [x] rerun passes the gate and publishes all 60 rows
- [x] audit trail shows every correction as published
- [x] books balance after recovery

### invalid_resend: PASS (23.8s)

A published transaction is re-sent with bad data, then corrected from quarantine.

- [x] pipeline succeeds
- [x] the transaction left fct_sales (latest delivery wins)
- [x] and is in quarantine, never in both
- [x] after the correction it is back in fct_sales exactly once
- [x] fct_sales row count is back where it was

### concurrent_run: PASS (12.1s)

A second run starts while another holds the pipeline lock.

- [x] second run exits with 'skipped' (3) without touching data
- [x] skip is recorded in the run history
- [x] once the lock is released the next run succeeds

### safe_rerun: PASS (23.3s)

The pipeline is run twice with no new data.

- [x] both runs succeed
- [x] fct_sales unchanged
- [x] monthly mart unchanged

**9 of 9 drills passed.**
