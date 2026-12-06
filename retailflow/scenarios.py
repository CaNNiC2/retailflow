"""Failure and recovery drills, run for real against a throwaway demo database.

Each drill breaks something on purpose, runs the real pipeline, checks what happened, then
recovers the way an operator would and checks again. Nothing is mocked: the same ingestion,
dbt project and quarantine tooling as a normal run.

    python -m retailflow.scenarios                     # all drills, report to stdout
    python -m retailflow.scenarios failed_dbt late_arriving
    python -m retailflow.scenarios --report docs/failure-drill-results.md

Demo mode only. Drills write extra files and a separate database under data/drills/, so the
main demo database is not touched.
"""

from __future__ import annotations

import argparse
import contextlib
import csv
import os
import shutil
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

from retailflow import quarantine, run_tracking
from retailflow.config import PROJECT_ROOT, load_settings
from retailflow.generate import GeneratorConfig, generate
from retailflow.pipeline import EXIT_SKIPPED, run_pipeline
from retailflow.schemas import SOURCE_COLUMNS
from retailflow.warehouse import Warehouse

DRILL_DATA = GeneratorConfig(seed=7, transactions=6_000, customers=600, products=120, stores=8)
SALES_COLUMNS = SOURCE_COLUMNS["sales"]


@dataclass
class Outcome:
    name: str
    summary: str
    checks: list[tuple[str, bool]] = field(default_factory=list)
    seconds: float = 0.0

    def check(self, description: str, ok: bool) -> None:
        self.checks.append((description, bool(ok)))

    @property
    def passed(self) -> bool:
        return bool(self.checks) and all(ok for _, ok in self.checks)


@contextlib.contextmanager
def env(**values: str) -> Iterator[None]:
    old = {k: os.environ.get(k) for k in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for key, value in old.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


class Drill:
    """A demo environment in its own folder, with helpers to break and inspect it."""

    def __init__(self, workdir: Path):
        self.workdir = workdir
        self.settings = load_settings(
            env={
                "RETAILFLOW_MODE": "demo",
                "RETAILFLOW_LANDING_DIR": str(workdir / "landing"),
                "RETAILFLOW_DUCKDB_PATH": str(workdir / "drills.duckdb"),
            },
            load_env_file=False,
        )
        self.target = workdir / "target"
        self._new_ids = 0

    @property
    def landing(self) -> Path:
        return self.settings.landing_dir

    def reset(self) -> None:
        shutil.rmtree(self.workdir, ignore_errors=True)
        generate(DRILL_DATA, "all", self.landing)
        rc = self.run()
        if rc != 0:
            raise RuntimeError("baseline pipeline run failed; drills cannot start")

    def run(self, dbt_vars: dict | None = None) -> int:
        with env(RETAILFLOW_DBT_QUIET="1", RETAILFLOW_RETRY_DELAY_S="0"):
            return run_pipeline(
                self.settings, target_path=self.target, trigger="drill", dbt_vars=dbt_vars
            )

    def query(self, sql: str, params: list | None = None) -> list[tuple]:
        with Warehouse(self.settings, component="drill") as wh:
            return wh.fetchall(sql, params)

    def scalar(self, sql: str, params: list | None = None):
        return self.query(sql, params)[0][0]

    def last_run(self) -> dict:
        with Warehouse(self.settings, component="drill") as wh:
            return run_tracking.recent_runs(wh, 1)[0]

    def fct(self) -> tuple[int, float]:
        count, revenue = self.query("SELECT count(*), sum(net_revenue) FROM marts.fct_sales")[0]
        return count, float(revenue or 0)

    def books_balance(self) -> bool:
        m = dict(self.query("SELECT measure, record_count FROM marts.mart_data_quality_summary"))
        return m["raw_rows"] == (
            m["duplicate_rows_removed"]
            + m.get("rows_replaced_by_corrections", 0)
            + m["quarantined_rows"]
            + m["valid_rows_in_fct"]
        )

    def new_sales_file(
        self,
        name: str,
        rows: int,
        month: str | None = None,
        transform: Callable[[int, dict], dict] | None = None,
    ) -> tuple[Path, list[str]]:
        """Write a sales file of brand-new transactions, copied from published ones."""
        template = self.query(
            f"""SELECT strftime(transaction_ts, '%Y-%m-%d %H:%M:%S'), store_id, customer_id,
                       product_id, quantity, unit_price, discount_pct, payment_method
                FROM marts.fct_sales ORDER BY transaction_id LIMIT {rows}"""
        )
        ids, out = [], []
        for i, (ts, store, customer, product, qty, price, disc, pay) in enumerate(template):
            self._new_ids += 1
            tx = f"D{self._new_ids:07d}"
            if month:
                ts = f"{month}-15{ts[10:]}"
            row = dict(
                zip(
                    SALES_COLUMNS,
                    [tx, ts, store, customer, product, qty, price, disc, pay],
                    strict=True,
                )
            )
            row = transform(i, row) if transform else row
            ids.append(tx)
            out.append(row)
        path = self.landing / name
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, SALES_COLUMNS)
            writer.writeheader()
            writer.writerows(out)
        return path, ids

    def in_fct(self, ids: list[str]) -> int:
        marks = ", ".join("?" * len(ids))
        return self.scalar(
            f"SELECT count(*) FROM marts.fct_sales WHERE transaction_id IN ({marks})", ids
        )

    def correct(self, ids: list[str], fix: dict, reason: str) -> Path:
        """Export the quarantined records, apply `fix` to them and submit the correction."""
        with Warehouse(self.settings, role="transformer", component="drill") as wh:
            records = [r for r in quarantine.quarantined(wh) if r["transaction_id"] in ids]
        fixes = self.workdir / "fixes.csv"
        quarantine.export([r | fix for r in records], fixes)
        rows = list(csv.DictReader(fixes.open(encoding="utf-8")))
        for row in rows:
            row["correction_reason"] = reason
        with fixes.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, quarantine.EXPORT_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        return quarantine.apply_corrections(self.settings, fixes, "drill operator")


# --- drills -----------------------------------------------------------------------------------


def duplicate_file(d: Drill) -> Outcome:
    o = Outcome("duplicate_file", "A file already loaded is delivered again under a new name.")
    before = d.fct()
    first = sorted(d.landing.glob("sales_2025_*.csv"))[0]
    shutil.copy(first, d.landing / "sales_redelivered_copy.csv")
    o.check("pipeline succeeds", d.run() == 0)
    o.check(
        "no file loaded (same checksum as an already-loaded file)",
        d.last_run()["files_loaded"] == 0,
    )
    o.check("fct_sales count and revenue unchanged", d.fct() == before)
    return o


def malformed_file(d: Drill) -> Outcome:
    o = Outcome("malformed_file", "A file with a broken row arrives next to good data.")
    good, ids = d.new_sales_file("sales_good_neighbour.csv", 25)
    bad = d.landing / "sales_malformed.csv"
    bad.write_text(",".join(SALES_COLUMNS) + "\nM0000001,2025-05-01 10:00:00,S001\n")
    o.check(
        "pipeline finishes as PARTIAL (good file loaded)",
        d.run() == 0 and d.last_run()["status"] == "PARTIAL",
    )
    status, error = d.query(
        "SELECT status, error_message FROM ops.ingestion_files WHERE file_name = ?", [bad.name]
    )[0]
    o.check(
        "bad file recorded as REJECTED with the reason",
        status == "REJECTED" and "column count" in error,
    )
    o.check("good file in the same delivery was published", d.in_fct(ids) == len(ids))
    o.check(
        "next run succeeds: the known bad file is skipped, not re-alerted",
        d.run() == 0 and d.last_run()["status"] == "SUCCESS",
    )
    fixed_lines = good.read_text().splitlines()[:2]
    bad.write_text(fixed_lines[0] + "\n" + fixed_lines[1].replace(ids[0], "M0000001", 1) + "\n")
    o.check(
        "corrected file (new content) is loaded and published",
        d.run() == 0 and d.in_fct(["M0000001"]) == 1,
    )
    return o


def interrupted_ingestion(d: Drill) -> Outcome:
    o = Outcome(
        "interrupted_ingestion",
        "The load crashes after COPY, before the file ledger is updated (simulated).",
    )
    raw_before = d.scalar("SELECT count(*) FROM raw.sales")
    path, ids = d.new_sales_file("sales_interrupted.csv", 40)
    with env(RETAILFLOW_FAULT="after_copy", RETAILFLOW_MAX_ATTEMPTS="1"):
        rc = d.run()
    run = d.last_run()
    o.check("pipeline FAILED at the ingestion step", rc == 1 and run["failed_step"] == "ingestion")
    o.check(
        "transaction rolled back: no partial rows in RAW",
        d.scalar("SELECT count(*) FROM raw.sales") == raw_before,
    )
    o.check(
        "file ledger says FAILED, so the file will be retried",
        d.scalar("SELECT status FROM ops.ingestion_files WHERE file_name = ?", [path.name])
        == "FAILED",
    )
    o.check("rerun loads the file once", d.run() == 0 and d.in_fct(ids) == len(ids))
    o.check(
        "RAW holds each row exactly once",
        d.scalar("SELECT count(*) FROM raw.sales WHERE _source_file = ?", [path.name]) == len(ids),
    )
    return o


def failed_dbt(d: Drill) -> Outcome:
    o = Outcome("failed_dbt", "fct_sales fails during dbt build (simulated with a dbt var).")
    before = d.fct()
    _, ids = d.new_sales_file("sales_during_outage.csv", 30)
    rc = d.run(dbt_vars={"fault_model": "fct_sales"})
    run = d.last_run()
    o.check(
        "pipeline FAILED at dbt_build and names the model",
        rc == 1
        and run["failed_step"] == "dbt_build"
        and "fct_sales" in (run["error_message"] or ""),
    )
    o.check("marts keep the last good state (nothing half-published)", d.fct() == before)
    o.check(
        "rerun without the fault publishes the waiting rows",
        d.run() == 0 and d.in_fct(ids) == len(ids),
    )
    o.check("books balance after recovery", d.books_balance())
    return o


def late_arriving(d: Drill) -> Outcome:
    o = Outcome("late_arriving", "March transactions arrive months late, in a new file.")
    march = "SELECT net_revenue FROM marts.mart_monthly_revenue WHERE month_start = '2025-03-01'"
    before = float(d.scalar(march))
    _, ids = d.new_sales_file("sales_late_drill.csv", 20, month="2025-03")
    o.check("pipeline succeeds", d.run() == 0)
    marks = ", ".join("?" * len(ids))
    months = d.query(
        f"SELECT DISTINCT month(date_day) FROM marts.fct_sales WHERE transaction_id IN ({marks})",
        ids,
    )
    o.check("late rows land in their original month (March)", months == [(3,)])
    added = float(
        d.scalar(
            f"SELECT sum(net_revenue) FROM marts.fct_sales WHERE transaction_id IN ({marks})", ids
        )
    )
    o.check(
        "March revenue in the monthly mart grows by exactly their revenue",
        abs(float(d.scalar(march)) - before - added) < 0.01,
    )
    return o


def failed_dq(d: Drill) -> Outcome:
    o = Outcome(
        "failed_dq",
        "Half of a 60-row file has quantity 0. The batch quality gate must stop publishing.",
    )
    before = d.fct()

    def break_half(i: int, row: dict) -> dict:
        return row | {"quantity": "0"} if i % 2 == 0 else row

    _, ids = d.new_sales_file("sales_bad_batch.csv", 60, transform=break_half)
    rc = d.run()
    run = d.last_run()
    o.check(
        "pipeline FAILED at dbt_build on the invalid-rate gate",
        rc == 1 and "invalid_rate" in (run["error_message"] or ""),
    )
    o.check("nothing from the batch was published, valid rows included", d.fct() == before)
    bad_ids = ids[::2]
    target = d.correct(bad_ids, {"quantity": "1"}, "drill: source confirmed quantity 1")
    o.check("corrections written as a normal landing file", target.exists())
    o.check("rerun passes the gate and publishes all 60 rows", d.run() == 0 and d.in_fct(ids) == 60)
    published = d.scalar(
        "SELECT count(*) FROM marts.mart_quarantine_corrections WHERE correction_file = ? "
        "AND current_status = 'published'",
        [target.name],
    )
    o.check("audit trail shows every correction as published", published == len(bad_ids))
    o.check("books balance after recovery", d.books_balance())
    return o


def invalid_resend(d: Drill) -> Outcome:
    o = Outcome(
        "invalid_resend",
        "A published transaction is re-sent with bad data, then corrected from quarantine.",
    )
    tx = d.scalar("SELECT min(transaction_id) FROM marts.fct_sales")
    count_before = d.fct()[0]

    def same_tx_bad_qty(_: int, row: dict) -> dict:
        return row | {"transaction_id": tx, "quantity": "-1"}

    d.new_sales_file("sales_resent.csv", 1, transform=same_tx_bad_qty)
    o.check("pipeline succeeds", d.run() == 0)
    o.check("the transaction left fct_sales (latest delivery wins)", d.in_fct([tx]) == 0)
    o.check(
        "and is in quarantine, never in both",
        d.scalar(
            "SELECT count(*) FROM intermediate.quarantine_sales WHERE transaction_id = ?", [tx]
        )
        == 1,
    )
    d.correct([tx], {"quantity": "1"}, "drill: resend was wrong, quantity is 1")
    o.check(
        "after the correction it is back in fct_sales exactly once",
        d.run() == 0 and d.in_fct([tx]) == 1,
    )
    o.check("fct_sales row count is back where it was", d.fct()[0] == count_before)
    return o


def concurrent_run(d: Drill) -> Outcome:
    o = Outcome("concurrent_run", "A second run starts while another holds the pipeline lock.")
    with Warehouse(d.settings, component="drill") as wh:
        run_tracking.acquire_lock(wh, "other-run-in-progress")
    o.check("second run exits with 'skipped' (3) without touching data", d.run() == EXIT_SKIPPED)
    o.check("skip is recorded in the run history", d.last_run()["status"] == "SKIPPED")
    with Warehouse(d.settings, component="drill") as wh:
        run_tracking.release_lock(wh, "other-run-in-progress")
    o.check("once the lock is released the next run succeeds", d.run() == 0)
    return o


def safe_rerun(d: Drill) -> Outcome:
    o = Outcome("safe_rerun", "The pipeline is run twice with no new data.")
    snapshot = (
        "SELECT month_start, net_revenue, transactions FROM marts.mart_monthly_revenue ORDER BY 1"
    )
    before_fct, before_months = d.fct(), d.query(snapshot)
    o.check("both runs succeed", d.run() == 0 and d.run() == 0)
    o.check("fct_sales unchanged", d.fct() == before_fct)
    o.check("monthly mart unchanged", d.query(snapshot) == before_months)
    return o


DRILLS: dict[str, Callable[[Drill], Outcome]] = {
    f.__name__: f
    for f in (
        duplicate_file,
        malformed_file,
        interrupted_ingestion,
        failed_dbt,
        late_arriving,
        failed_dq,
        invalid_resend,
        concurrent_run,
        safe_rerun,
    )
}


def run_drills(names: list[str], workdir: Path) -> list[Outcome]:
    drill = Drill(workdir)
    drill.reset()
    outcomes = []
    for name in names:
        started = time.monotonic()
        try:
            outcome = DRILLS[name](drill)
        except Exception as exc:  # a crash is a failed drill, keep going with the others
            outcome = Outcome(name, "crashed")
            outcome.check(f"drill raised {type(exc).__name__}: {exc}", False)
        outcome.seconds = round(time.monotonic() - started, 1)
        outcomes.append(outcome)
    return outcomes


def report(outcomes: list[Outcome]) -> str:
    lines = []
    for o in outcomes:
        lines.append(f"### {o.name}: {'PASS' if o.passed else 'FAIL'} ({o.seconds}s)\n")
        lines.append(f"{o.summary}\n")
        lines.extend(f"- [{'x' if ok else ' '}] {text}" for text, ok in o.checks)
        lines.append("")
    passed = sum(o.passed for o in outcomes)
    lines.append(f"**{passed} of {len(outcomes)} drills passed.**")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run failure and recovery drills (demo mode)")
    parser.add_argument("drills", nargs="*", help=f"default: all of {', '.join(DRILLS)}")
    parser.add_argument("--workdir", type=Path, default=PROJECT_ROOT / "data" / "drills")
    parser.add_argument("--report", type=Path, help="also write the Markdown report here")
    args = parser.parse_args(argv)
    unknown = [name for name in args.drills if name not in DRILLS]
    if unknown:
        parser.error(f"unknown drill(s) {unknown}; choose from {list(DRILLS)}")
    if not load_settings().is_demo:
        print("Drills run in demo mode only: they write test files and break things on purpose.")
        return 2
    outcomes = run_drills(args.drills or list(DRILLS), args.workdir)
    text = report(outcomes)
    print(text)
    if args.report:
        args.report.write_text(text + "\n", encoding="utf-8")
    return 0 if all(o.passed for o in outcomes) else 1


if __name__ == "__main__":
    sys.exit(main())
