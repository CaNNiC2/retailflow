"""Ingestion pipeline: landing CSV files -> RAW tables, with run and file tracking.

For debugging only: `python -m retailflow.pipeline` is the entry point for real runs, because it
also takes the pipeline lock and records the run in OPS.PIPELINE_RUNS.

Usage:
    python -m retailflow.ingest              # mode taken from RETAILFLOW_MODE (demo by default)
    python -m retailflow.ingest --landing-dir path/to/files
"""

from __future__ import annotations

import argparse
import sys
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from retailflow.config import Settings, load_settings
from retailflow.loaders import DuckDBLoader, Loader, SnowflakeLoader
from retailflow.logging_utils import get_logger
from retailflow.retry import with_retry
from retailflow.validation import file_checksum, validate_file

log = get_logger("retailflow.ingest")


@dataclass
class RunSummary:
    run_id: str
    status: str = "RUNNING"
    error: str | None = None
    seen: int = 0
    loaded: int = 0
    skipped: int = 0
    failed: int = 0
    rows: int = 0
    loaded_files: list[str] = field(default_factory=list)
    failed_files: list[str] = field(default_factory=list)

    def counts(self) -> dict:
        return {
            "seen": self.seen,
            "loaded": self.loaded,
            "skipped": self.skipped,
            "failed": self.failed,
            "rows": self.rows,
        }


def make_loader(settings: Settings, run_id: str) -> Loader:
    if settings.is_demo:
        return with_retry(lambda: DuckDBLoader(settings.duckdb_path), "open DuckDB")
    return with_retry(lambda: SnowflakeLoader(settings.snowflake, run_id), "connect to Snowflake")


def run_ingestion(landing_dir: Path, loader: Loader, run_id: str | None = None) -> RunSummary:
    """Load every new, valid CSV in landing_dir. Already-loaded files are skipped."""
    summary = RunSummary(run_id=run_id or str(uuid.uuid4()))
    loader.start_run(summary.run_id)
    log.info(
        "run_started",
        extra={"run_id": summary.run_id, "mode": loader.mode, "landing_dir": str(landing_dir)},
    )
    run_error = None
    try:
        # Reference data first, so a run never loads sales before the products they point to.
        order = {"stores": 0, "products": 1, "customers": 2, "sales": 3}
        files = sorted(
            landing_dir.glob("*.csv"),
            key=lambda p: (order.get(validate_file(p).entity or "", 9), p.name),
        )
        for path in files:
            summary.seen += 1
            _process_file(path, loader, summary)
    except Exception as exc:  # unexpected (e.g. lost connection): mark the run as failed
        run_error = f"{type(exc).__name__}: {exc}"
        log.exception("run_crashed", extra={"run_id": summary.run_id})

    if run_error:
        summary.status = "FAILED"
    elif summary.failed:
        summary.status = "PARTIAL" if summary.loaded else "FAILED"
    else:
        summary.status = "SUCCESS"
    summary.error = run_error or (
        f"failed files: {', '.join(summary.failed_files)}" if summary.failed else None
    )
    loader.finish_run(summary.run_id, summary.status, summary.counts(), summary.error)
    log.info(
        "run_finished",
        extra={"run_id": summary.run_id, "status": summary.status, **summary.counts()},
    )
    return summary


def _process_file(path: Path, loader: Loader, summary: RunSummary) -> None:
    checksum = file_checksum(path)
    ctx = {"run_id": summary.run_id, "file": path.name, "checksum": checksum[:12]}
    status = loader.file_status(checksum)
    if status == "LOADED":
        summary.skipped += 1
        log.info("file_skipped_already_loaded", extra=ctx)
        return
    if status == "REJECTED":
        # Same content as a file already rejected and alerted on: it would fail validation the
        # same way. Skip it so one bad delivery does not fail every later run. A corrected file
        # has different content (a new checksum) and is processed normally.
        summary.skipped += 1
        log.warning("file_skipped_already_rejected", extra=ctx)
        return

    validation = validate_file(path)
    record = {
        "checksum": checksum,
        "file_name": path.name,
        "entity": validation.entity,
        "run_id": summary.run_id,
        "rows_in_file": validation.row_count,
        "rows_loaded": 0,
    }
    if not validation.ok:
        summary.failed += 1
        summary.failed_files.append(path.name)
        loader.record_file(
            record | {"status": "REJECTED", "error_message": "; ".join(validation.errors)}
        )
        log.warning("file_rejected", extra=ctx | {"errors": validation.errors})
        return

    batch_id = str(uuid.uuid4())
    try:
        # Each attempt runs in its own transaction, so a retry starts from a clean state.
        rows = with_retry(
            lambda: loader.load_file(
                validation.entity, path, batch_id, record | {"batch_id": batch_id}
            ),
            f"load {path.name}",
        )
    except Exception as exc:
        summary.failed += 1
        summary.failed_files.append(path.name)
        loader.record_file(
            record
            | {
                "batch_id": batch_id,
                "status": "FAILED",
                "error_message": f"{type(exc).__name__}: {exc}"[:1000],
            }
        )
        log.error("file_load_failed", extra=ctx | {"error": str(exc)[:500]})
        return

    summary.loaded += 1
    summary.rows += rows
    summary.loaded_files.append(path.name)
    log.info(
        "file_loaded", extra=ctx | {"batch_id": batch_id, "entity": validation.entity, "rows": rows}
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load landing CSV files into RAW")
    parser.add_argument("--landing-dir", type=Path, default=None)
    args = parser.parse_args(argv)

    settings = load_settings()
    landing = args.landing_dir or settings.landing_dir
    if not landing.is_dir():
        log.error("landing_dir_missing", extra={"landing_dir": str(landing)})
        return 2
    run_id = str(uuid.uuid4())
    loader = make_loader(settings, run_id)
    try:
        summary = run_ingestion(landing, loader, run_id)
    finally:
        loader.close()
    print(
        f"[{settings.mode}] run {summary.status}: loaded={summary.loaded} "
        f"skipped={summary.skipped} failed={summary.failed} rows={summary.rows}"
    )
    return 0 if summary.status == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
