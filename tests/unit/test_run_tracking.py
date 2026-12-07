"""Pipeline lock, run history and dbt retry decisions (no dbt, no network)."""

import pytest

from retailflow import run_tracking
from retailflow.config import load_settings
from retailflow.pipeline import is_transient_dbt_failure
from retailflow.warehouse import Warehouse, utcnow


@pytest.fixture
def settings(tmp_path):
    return load_settings(
        env={"RETAILFLOW_MODE": "demo", "RETAILFLOW_DUCKDB_PATH": str(tmp_path / "rf.duckdb")},
        load_env_file=False,
    )


def test_lock_blocks_a_second_run_until_released(settings):
    with Warehouse(settings) as wh:
        assert run_tracking.acquire_lock(wh, "run-a") is None
        assert run_tracking.acquire_lock(wh, "run-b") == "run-a"
        run_tracking.release_lock(wh, "run-b")  # not the holder: no effect
        assert run_tracking.acquire_lock(wh, "run-b") == "run-a"
        run_tracking.release_lock(wh, "run-a")
        assert run_tracking.acquire_lock(wh, "run-b") is None


def test_stale_lock_from_a_crashed_run_is_taken_over(settings, monkeypatch):
    with Warehouse(settings) as wh:
        assert run_tracking.acquire_lock(wh, "crashed-run") is None
        monkeypatch.setenv("RETAILFLOW_LOCK_STALE_AFTER_S", "-1")
        assert run_tracking.acquire_lock(wh, "next-run") is None


def test_run_history_records_status_and_duration(settings):
    run = {"run_id": "r1", "mode": "demo", "trigger": "cli", "started_at": utcnow()}
    with Warehouse(settings) as wh:
        run_tracking.start_run(wh, run)
        run.update(status="FAILED", duration_s=4.2, failed_step="dbt_build", error_message="x")
        run_tracking.finish_run(wh, run)
        row = wh.fetchall("SELECT status, duration_s, failed_step FROM ops.pipeline_runs")
    assert row == [("FAILED", 4.2, "dbt_build")]


def test_only_dbt_errors_with_connection_messages_are_retried():
    timeout = {"node": "fct_sales", "status": "error", "message": "Connection timed out"}
    sql_error = {"node": "fct_sales", "status": "error", "message": "invalid identifier"}
    test_fail = {"node": "unique_x", "status": "fail", "message": "Got 3 results"}
    assert is_transient_dbt_failure([timeout])
    assert not is_transient_dbt_failure([sql_error])
    assert not is_transient_dbt_failure([timeout, test_fail])
    assert not is_transient_dbt_failure([])


def test_recent_runs_newest_first(settings):
    with Warehouse(settings) as wh:
        for i in range(3):
            run = {"run_id": f"r{i}", "mode": "demo", "trigger": "schedule", "started_at": utcnow()}
            run_tracking.start_run(wh, run)
            run.update(status="SUCCESS", duration_s=float(i))
            run_tracking.finish_run(wh, run)
        runs = run_tracking.recent_runs(wh, limit=2)
    assert [r["duration_s"] for r in runs] == [2.0, 1.0]
    assert runs[0]["triggered_by"] == "schedule"
