"""Checks of the Snowflake integration that need no Snowflake account.

These verify the SQL we *send* and the DDL we *ship* are consistent. They do not prove the
SQL runs on Snowflake; that is covered by tests/snowflake (skipped without credentials).
"""

import re
import sys
import types
from pathlib import Path

import pytest

from retailflow.config import SnowflakeConfig
from retailflow.schemas import METADATA_COLUMNS, SOURCE_COLUMNS

DDL = (Path(__file__).resolve().parents[2] / "snowflake" / "02_raw_and_ops_objects.sql").read_text()


def _table_columns(table: str) -> list[str]:
    body = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\);", DDL, re.S).group(1)
    body = re.sub(r"--[^\n]*", "", body)
    return [part.split()[0].lower() for part in body.split(",") if part.strip()]


def test_raw_ddl_matches_source_schemas():
    for entity, cols in SOURCE_COLUMNS.items():
        assert _table_columns(f"RAW.{entity.upper()}") == cols + METADATA_COLUMNS


class FakeCursor:
    def __init__(self, log, rows_loaded):
        self.log, self.rows_loaded, self.description = log, rows_loaded, None
        self._rows = []

    def execute(self, sql, params=None):
        self.log.append((" ".join(sql.split()), params))
        if sql.lstrip().upper().startswith("COPY INTO"):
            self.description = [("file",), ("status",), ("rows_parsed",), ("rows_loaded",)]
            self._rows = [("s/sales.csv.gz", "LOADED", self.rows_loaded, self.rows_loaded)]
        return self

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return None


class FakeConnection:
    def __init__(self, rows_loaded, **kwargs):
        self.kwargs, self.log, self.rows_loaded = kwargs, [], rows_loaded

    def cursor(self):
        return FakeCursor(self.log, self.rows_loaded)

    def close(self):
        pass


def _loader(monkeypatch, rows_loaded=2):
    holder = {}

    def connect(**kwargs):
        holder["conn"] = FakeConnection(rows_loaded, **kwargs)
        return holder["conn"]

    fake_module = types.ModuleType("snowflake.connector")
    fake_module.connect = connect
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_module)
    monkeypatch.setitem(sys.modules, "snowflake", types.ModuleType("snowflake"))
    sys.modules["snowflake"].connector = fake_module

    from retailflow.loaders import SnowflakeLoader

    config = SnowflakeConfig(
        "acc",
        "svc",
        "RETAILFLOW_WH",
        "RETAILFLOW",
        "/k.p8",
        None,
        None,
        "RETAILFLOW_LOADER",
        "RETAILFLOW_TRANSFORMER",
        "RETAILFLOW_ANALYST",
    )
    return SnowflakeLoader(config, run_id="run-1"), holder


def test_loader_connects_with_loader_role_and_query_tag(monkeypatch):
    _, holder = _loader(monkeypatch)
    kwargs = holder["conn"].kwargs
    assert kwargs["role"] == "RETAILFLOW_LOADER"
    assert '"component": "ingestion"' in kwargs["session_parameters"]["QUERY_TAG"]
    assert kwargs["session_parameters"]["TIMEZONE"] == "UTC"


def test_load_file_uses_put_copy_into_and_merge_in_one_transaction(monkeypatch, tmp_path):
    loader, holder = _loader(monkeypatch, rows_loaded=2)
    path = tmp_path / "sales_2025_01.csv"
    path.write_text("x")
    record = {
        "checksum": "a" * 64,
        "file_name": path.name,
        "entity": "sales",
        "run_id": "run-1",
        "batch_id": "b-1",
        "rows_in_file": 2,
    }
    assert loader.load_file("sales", path, "b-1", record) == 2

    statements = [sql for sql, _ in holder["conn"].log]
    kinds = [s.split()[0].upper() for s in statements]
    assert kinds == ["PUT", "BEGIN", "COPY", "MERGE", "COMMIT"]
    copy_sql = statements[2]
    # one stage folder per load attempt (batch id), so COPY never skips a retried file
    assert "FROM @RAW.LANDING_STAGE/sales/b-1/" in copy_sql
    assert "METADATA$FILE_ROW_NUMBER" in copy_sql
    assert "ON_ERROR = 'ABORT_STATEMENT'" in copy_sql


def test_row_count_mismatch_rolls_back(monkeypatch, tmp_path):
    loader, holder = _loader(monkeypatch, rows_loaded=1)
    path = tmp_path / "sales_2025_01.csv"
    path.write_text("x")
    record = {
        "checksum": "b" * 64,
        "file_name": path.name,
        "entity": "sales",
        "run_id": "run-1",
        "batch_id": "b-1",
        "rows_in_file": 2,
    }
    with pytest.raises(RuntimeError, match="row count mismatch"):
        loader.load_file("sales", path, "b-1", record)
    assert holder["conn"].log[-1][0] == "ROLLBACK"


def test_fault_after_copy_rolls_back_without_ledger_update(monkeypatch, tmp_path):
    loader, holder = _loader(monkeypatch, rows_loaded=2)
    monkeypatch.setenv("RETAILFLOW_FAULT", "after_copy")
    path = tmp_path / "sales_2025_01.csv"
    path.write_text("x")
    record = {"checksum": "a" * 64, "file_name": path.name, "entity": "sales", "rows_in_file": 2}
    with pytest.raises(RuntimeError, match="simulated failure"):
        loader.load_file("sales", path, "b-1", record)
    kinds = [sql.split()[0].upper() for sql, _ in holder["conn"].log]
    assert kinds == ["PUT", "BEGIN", "COPY", "ROLLBACK"]


SCRIPTS = sorted((Path(__file__).resolve().parents[2] / "snowflake").glob("*.sql"))


def _created(kind: str) -> set[str]:
    pattern = rf"^CREATE (?:OR REPLACE )?{kind} (?:IF NOT EXISTS )?(\w+)"
    return {
        name.upper() for path in SCRIPTS for name in re.findall(pattern, path.read_text(), re.M)
    }


@pytest.mark.parametrize("kind", ["ROLE", "DATABASE", "WAREHOUSE", "USER", "RESOURCE MONITOR"])
def test_teardown_removes_every_account_level_object(kind):
    teardown = next(p for p in SCRIPTS if p.name.startswith("99_")).read_text()
    dropped = {name.upper() for name in re.findall(rf"DROP {kind} IF EXISTS (\w+)", teardown)}
    assert _created(kind) and _created(kind) <= dropped


def test_demo_scripts_say_they_have_not_run_on_snowflake():
    """Scripts 06+ were written without an account. Each says so until it is validated."""
    for path in SCRIPTS:
        if path.name[:2].isdigit() and 6 <= int(path.name[:2]) < 99:
            assert "NOT YET RUN ON SNOWFLAKE" in path.read_text(), path.name
