"""End-to-end pipeline run: lock -> ingest -> dbt source freshness -> dbt build -> record.

Every run is recorded in OPS.PIPELINE_RUNS with its trigger, duration, status, the step that
failed and why. Overlapping runs are refused (OPS.PIPELINE_LOCK). Transient errors are retried
(retailflow.retry), and a configured webhook is notified when a run fails (retailflow.notify).

Usage:
    python -m retailflow.pipeline                   # mode from RETAILFLOW_MODE (demo by default)
    python -m retailflow.pipeline --skip-ingest     # only re-run dbt
    python -m retailflow.pipeline --trigger schedule

Exit codes: 0 success or partial load, 1 failed, 3 skipped because another run holds the lock.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

from retailflow import dbt_results, notify, run_tracking
from retailflow.config import PROJECT_ROOT, Settings, load_settings
from retailflow.ingest import make_loader, run_ingestion
from retailflow.logging_utils import get_logger
from retailflow.retry import with_retry
from retailflow.warehouse import Warehouse, utcnow

DBT_DIR = PROJECT_ROOT / "dbt"
EXIT_SKIPPED = 3
# dbt "error" results whose message contains one of these are worth one `dbt retry`.
# Test failures ("fail") and SQL errors are never retried: they would fail the same way again.
TRANSIENT_DBT_MESSAGES = (
    "timeout",
    "timed out",
    "connection",
    "could not connect",
    "network",
    "could not set lock",
    "service unavailable",
)
log = get_logger("retailflow.pipeline")


def dbt_env(settings: Settings, target_path: Path) -> dict[str, str]:
    env = dict(os.environ)
    env["DBT_PROFILES_DIR"] = str(DBT_DIR)
    env["DBT_TARGET"] = "demo" if settings.is_demo else "snowflake"
    env["DBT_TARGET_PATH"] = str(target_path)
    env["DBT_DUCKDB_PATH"] = str(settings.duckdb_path)
    env.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    return env


def run_dbt(args: list[str], env: dict[str, str]) -> int:
    executable = shutil.which("dbt") or str(Path(sys.executable).parent / "dbt")
    log.info("dbt_started", extra={"dbt_args": args, "target": env["DBT_TARGET"]})
    # RETAILFLOW_DBT_QUIET=1 hides dbt's console output (drills); results are still stored.
    quiet = env.get("RETAILFLOW_DBT_QUIET") == "1"
    completed = subprocess.run(
        [executable, *args],
        cwd=DBT_DIR,
        env=env,
        check=False,
        stdout=subprocess.DEVNULL if quiet else None,
    )
    log.info("dbt_finished", extra={"dbt_args": args, "returncode": completed.returncode})
    return completed.returncode


def is_transient_dbt_failure(found: list[dict]) -> bool:
    errors = [p for p in found if p["status"] != "fail"]
    return (
        bool(errors)
        and len(errors) == len(found)
        and all(any(m in p["message"].lower() for m in TRANSIENT_DBT_MESSAGES) for p in errors)
    )


def _store(settings: Settings, path: Path) -> None:
    if path.exists():
        dbt_results.store_results(settings, dbt_results.parse_results(path))


def _run_steps(settings, run, skip_ingest, target_path, dbt_vars) -> None:
    """Run the pipeline steps, filling in `run` as it goes."""
    if not skip_ingest:
        run["current_step"] = "ingestion"
        loader = make_loader(settings, run["run_id"])
        try:
            summary = run_ingestion(settings.landing_dir, loader, run["run_id"])
        finally:
            loader.close()
        run.update(
            ingestion_status=summary.status,
            files_loaded=summary.loaded,
            rows_loaded=summary.rows,
        )
        if summary.status == "FAILED":
            run.update(status="FAILED", failed_step="ingestion", error_message=summary.error)
            return
        if summary.status == "PARTIAL":
            run["error_message"] = summary.error

    env = dbt_env(settings, target_path)
    vars_args = ["--vars", json.dumps(dbt_vars)] if dbt_vars else []

    run["current_step"] = "source_freshness"
    run["freshness_rc"] = run_dbt(["source", "freshness"], env)
    _store(settings, target_path / "sources.json")

    run["current_step"] = "dbt_build"
    results = target_path / "run_results.json"
    build_rc = run_dbt(["build", *vars_args], env)
    run["dbt_attempts"] = 1
    _store(settings, results)
    if build_rc and is_transient_dbt_failure(dbt_results.problems(results)):
        log.warning("dbt_transient_failure_retrying")
        build_rc = run_dbt(["retry"], env)  # re-runs only the failed and skipped nodes
        run["dbt_attempts"] = 2
        _store(settings, results)
    run["dbt_build_rc"] = build_rc

    if build_rc:
        found = dbt_results.problems(results)
        names = ", ".join(f"{p['node']} ({p['status']})" for p in found[:10])
        run.update(status="FAILED", failed_step="dbt_build", error_message=names or "dbt failed")
    elif run["freshness_rc"]:
        run.update(
            status="FAILED",
            failed_step="source_freshness",
            error_message="raw.sales is older than the freshness error threshold",
        )
    elif run.get("ingestion_status") == "PARTIAL":
        run["status"] = "PARTIAL"
        run["failed_step"] = "ingestion"
    else:
        run["status"] = "SUCCESS"


def run_pipeline(
    settings: Settings,
    skip_ingest: bool = False,
    target_path: Path | None = None,
    trigger: str = "cli",
    dbt_vars: dict | None = None,
) -> int:
    target_path = target_path or DBT_DIR / "target"
    run = {
        "run_id": str(uuid.uuid4()),
        "mode": settings.mode,
        "trigger": trigger,
        "started_at": utcnow(),
        "dbt_attempts": 0,
    }
    started = time.monotonic()

    def ops() -> Warehouse:
        return with_retry(lambda: Warehouse(settings, component="pipeline"), "connect for OPS")

    with ops() as wh:
        holder = run_tracking.acquire_lock(wh, run["run_id"])
        if holder:
            run.update(
                status="SKIPPED",
                finished_at=utcnow(),
                duration_s=0.0,
                failed_step="lock",
                error_message=f"another pipeline run is in progress ({holder})",
            )
            run_tracking.record_skipped_run(wh, run)
            log.warning(
                "pipeline_skipped_locked", extra={"run_id": run["run_id"], "holder": holder}
            )
            return EXIT_SKIPPED
        run_tracking.start_run(wh, run)
    log.info("pipeline_started", extra={k: run[k] for k in ("run_id", "mode", "trigger")})

    try:
        _run_steps(settings, run, skip_ingest, target_path, dbt_vars)
    except Exception as exc:
        log.exception("pipeline_crashed", extra={"run_id": run["run_id"]})
        run.update(
            status="FAILED",
            failed_step=run.get("current_step"),
            error_message=f"{type(exc).__name__}: {exc}"[:1000],
        )
    finally:
        run["finished_at"] = utcnow()
        run["duration_s"] = round(time.monotonic() - started, 2)
        run.setdefault("status", "FAILED")
        with ops() as wh:
            run_tracking.finish_run(wh, run)
            run_tracking.release_lock(wh, run["run_id"])
        notify.send(run)
        _write_github_summary(run)
        log.info(
            "pipeline_finished",
            extra={k: run.get(k) for k in ("run_id", "status", "duration_s", "failed_step")},
        )
    return 0 if run["status"] in ("SUCCESS", "PARTIAL") else 1


def _write_github_summary(run: dict) -> None:
    """Add a one-line result to the GitHub Actions job summary when running there."""
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    line = (
        f"| {run['status']} | {run['mode']} | {run['trigger']} | {run['duration_s']}s | "
        f"{run.get('failed_step') or ''} | {(run.get('error_message') or '')[:200]} |\n"
    )
    with open(path, "a", encoding="utf-8") as fh:
        if fh.tell() == 0:
            fh.write("| status | mode | trigger | duration | failed step | error |\n")
            fh.write("| --- | --- | --- | --- | --- | --- |\n")
        fh.write(line)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the RetailFlow pipeline")
    parser.add_argument("--skip-ingest", action="store_true")
    parser.add_argument(
        "--trigger",
        default=os.environ.get("RETAILFLOW_TRIGGER", "cli"),
        help="what started the run (cli, schedule, manual); stored in OPS.PIPELINE_RUNS",
    )
    args = parser.parse_args(argv)
    settings = load_settings()
    print(
        f"RetailFlow pipeline running in {settings.mode.upper()} mode"
        + (" (local DuckDB, not Snowflake)" if settings.is_demo else "")
    )
    return run_pipeline(settings, skip_ingest=args.skip_ingest, trigger=args.trigger)


if __name__ == "__main__":
    sys.exit(main())
