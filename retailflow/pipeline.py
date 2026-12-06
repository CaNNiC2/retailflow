"""End-to-end pipeline: ingest new files -> dbt source freshness -> dbt build -> store results.

Usage:
    python -m retailflow.pipeline                 # mode from RETAILFLOW_MODE (demo by default)
    python -m retailflow.pipeline --skip-ingest   # only re-run dbt
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

from retailflow import dbt_results
from retailflow.config import PROJECT_ROOT, Settings, load_settings
from retailflow.ingest import make_loader, run_ingestion
from retailflow.logging_utils import get_logger

DBT_DIR = PROJECT_ROOT / "dbt"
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
    completed = subprocess.run([executable, *args], cwd=DBT_DIR, env=env, check=False)
    log.info("dbt_finished", extra={"dbt_args": args, "returncode": completed.returncode})
    return completed.returncode


def run_pipeline(
    settings: Settings, skip_ingest: bool = False, target_path: Path | None = None
) -> int:
    target_path = target_path or DBT_DIR / "target"
    if not skip_ingest:
        run_id = str(uuid.uuid4())
        loader = make_loader(settings, run_id)
        try:
            summary = run_ingestion(settings.landing_dir, loader, run_id)
        finally:
            loader.close()
        if summary.status == "FAILED":
            log.error("pipeline_stopped_ingestion_failed", extra={"run_id": run_id})
            return 1

    env = dbt_env(settings, target_path)
    stored = 0
    # Freshness first: warns (or errors) when RAW has not received data recently.
    freshness_rc = run_dbt(["source", "freshness"], env)
    if (target_path / "sources.json").exists():
        stored += dbt_results.store_results(
            settings, dbt_results.parse_results(target_path / "sources.json")
        )

    build_rc = run_dbt(["build"], env)
    if (target_path / "run_results.json").exists():
        stored += dbt_results.store_results(
            settings, dbt_results.parse_results(target_path / "run_results.json")
        )
    log.info(
        "pipeline_finished",
        extra={
            "mode": settings.mode,
            "dbt_build_rc": build_rc,
            "freshness_rc": freshness_rc,
            "results_stored": stored,
        },
    )
    return build_rc or freshness_rc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the RetailFlow pipeline")
    parser.add_argument("--skip-ingest", action="store_true")
    args = parser.parse_args(argv)
    settings = load_settings()
    print(
        f"RetailFlow pipeline running in {settings.mode.upper()} mode"
        + (" (local DuckDB, not Snowflake)" if settings.is_demo else "")
    )
    return run_pipeline(settings, skip_ingest=args.skip_ingest)


if __name__ == "__main__":
    sys.exit(main())
