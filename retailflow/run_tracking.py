"""Pipeline run history (OPS.PIPELINE_RUNS) and a lease lock that stops runs overlapping.

Why a lock: two overlapping runs could both decide the same file is new and load it twice,
and dbt could read RAW while another run is still loading it. The lock is a single row in
OPS.PIPELINE_LOCK. A run takes it only if it is free or older than the stale timeout (a run
that crashed without releasing it). GitHub Actions also has a concurrency group; this lock
covers runs started from anywhere else (a laptop, a second scheduler).
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

from retailflow.warehouse import Warehouse, utcnow

LOCK_NAME = "pipeline"


def stale_after_s() -> int:
    return int(os.environ.get("RETAILFLOW_LOCK_STALE_AFTER_S", str(2 * 60 * 60)))


def acquire_lock(wh: Warehouse, run_id: str) -> str | None:
    """Take the lock for run_id. Returns None on success, else the run_id that holds it."""
    wh.execute(
        "MERGE INTO ops.pipeline_lock t USING (SELECT ? AS lock_name) s "
        "ON t.lock_name = s.lock_name "
        "WHEN NOT MATCHED THEN INSERT (lock_name, run_id, acquired_at) "
        "VALUES (s.lock_name, NULL, NULL)",
        [LOCK_NAME],
    )
    now = utcnow()
    stale_before = now - timedelta(seconds=stale_after_s())
    wh.execute(
        "UPDATE ops.pipeline_lock SET run_id = ?, acquired_at = ? "
        "WHERE lock_name = ? AND (run_id IS NULL OR acquired_at < ?)",
        [run_id, now, LOCK_NAME, stale_before],
    )
    holder = wh.fetchall("SELECT run_id FROM ops.pipeline_lock WHERE lock_name = ?", [LOCK_NAME])
    current = holder[0][0] if holder else None
    return None if current == run_id else current


def release_lock(wh: Warehouse, run_id: str) -> None:
    wh.execute(
        "UPDATE ops.pipeline_lock SET run_id = NULL, acquired_at = NULL "
        "WHERE lock_name = ? AND run_id = ?",
        [LOCK_NAME, run_id],
    )


def start_run(wh: Warehouse, run: dict) -> None:
    wh.execute(
        "INSERT INTO ops.pipeline_runs (run_id, mode, triggered_by, status, started_at) "
        "VALUES (?, ?, ?, ?, ?)",
        [run["run_id"], run["mode"], run["trigger"], "RUNNING", run["started_at"]],
    )


FINISH_COLUMNS = [
    "status",
    "finished_at",
    "duration_s",
    "ingestion_status",
    "files_loaded",
    "rows_loaded",
    "dbt_build_rc",
    "freshness_rc",
    "dbt_attempts",
    "failed_step",
    "error_message",
]


def finish_run(wh: Warehouse, run: dict) -> None:
    assignments = ", ".join(f"{c} = ?" for c in FINISH_COLUMNS)
    wh.execute(
        f"UPDATE ops.pipeline_runs SET {assignments} WHERE run_id = ?",
        [run.get(c) for c in FINISH_COLUMNS] + [run["run_id"]],
    )


def record_skipped_run(wh: Warehouse, run: dict) -> None:
    start_run(wh, run)
    finish_run(wh, run)


HISTORY_COLUMNS = [
    "started_at",
    "triggered_by",
    "mode",
    "status",
    "duration_s",
    "files_loaded",
    "rows_loaded",
    "dbt_attempts",
    "failed_step",
    "error_message",
]


def recent_runs(wh: Warehouse, limit: int = 10) -> list[dict]:
    rows = wh.fetchall(
        f"SELECT {', '.join(HISTORY_COLUMNS)} FROM ops.pipeline_runs "
        "ORDER BY started_at DESC LIMIT ?",
        [limit],
    )
    return [dict(zip(HISTORY_COLUMNS, row, strict=True)) for row in rows]


def main(argv: list[str] | None = None) -> int:
    """Print recent pipeline runs as a Markdown table (used in the GitHub Actions summary)."""
    import argparse
    import json

    from retailflow.config import load_settings

    parser = argparse.ArgumentParser(description="Show recent pipeline runs")
    parser.add_argument("--last", type=int, default=10)
    parser.add_argument("--json", type=Path, help="also write the runs to this JSON file")
    args = parser.parse_args(argv)
    with Warehouse(load_settings(), component="run_history") as wh:
        runs = recent_runs(wh, args.last)
    if args.json:
        args.json.write_text(json.dumps(runs, indent=2, default=str))
    print("| " + " | ".join(HISTORY_COLUMNS) + " |")
    print("|" + " --- |" * len(HISTORY_COLUMNS))
    for run in runs:
        cells = ["" if v is None else str(v).replace("|", "/")[:120] for v in run.values()]
        print("| " + " | ".join(cells) + " |")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
