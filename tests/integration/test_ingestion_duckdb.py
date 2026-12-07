"""Local integration tests: the real ingestion code against a DuckDB file (demo mode)."""

import shutil

import pytest

from retailflow.generate import GeneratorConfig, generate
from retailflow.ingest import run_ingestion
from retailflow.loaders import DuckDBLoader

pytestmark = pytest.mark.integration
SMALL = dict(transactions=2_000, customers=200, products=50, stores=5)


@pytest.fixture
def loader(tmp_path):
    ldr = DuckDBLoader(tmp_path / "test.duckdb")
    yield ldr
    ldr.close()


def _count(loader, table):
    return loader.con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_initial_load_keeps_every_raw_row_with_lineage(tmp_path, loader):
    landing = tmp_path / "landing"
    written, manifest = generate(GeneratorConfig(**SMALL), "all", landing)
    summary = run_ingestion(landing, loader)
    assert summary.status == "SUCCESS"
    assert summary.loaded == len(written)
    assert _count(loader, "raw.sales") == manifest.raw_sales_rows  # duplicates kept in RAW
    nulls = loader.con.execute(
        "SELECT count(*) FROM raw.sales WHERE _batch_id IS NULL OR _source_file IS NULL "
        "OR _source_row IS NULL OR _loaded_at IS NULL"
    ).fetchone()[0]
    assert nulls == 0


def test_rerun_skips_already_loaded_files(tmp_path, loader):
    landing = tmp_path / "landing"
    generate(GeneratorConfig(**SMALL), "all", landing)
    first = run_ingestion(landing, loader)
    rows_after_first = _count(loader, "raw.sales")
    second = run_ingestion(landing, loader)
    assert second.loaded == 0 and second.skipped == first.loaded
    assert second.status == "SUCCESS"
    assert _count(loader, "raw.sales") == rows_after_first


def test_redelivered_file_under_new_name_is_skipped(tmp_path, loader):
    landing = tmp_path / "landing"
    generate(GeneratorConfig(**SMALL), "initial", landing)
    run_ingestion(landing, loader)
    shutil.copy(landing / "sales_2025_01.csv", landing / "sales_2025_01_resent.csv")
    summary = run_ingestion(landing, loader)
    assert summary.loaded == 0 and summary.skipped == summary.seen


def test_incremental_release_loads_only_new_files(tmp_path, loader):
    landing = tmp_path / "landing"
    generate(GeneratorConfig(**SMALL), "initial", landing)
    run_ingestion(landing, loader)
    before = _count(loader, "raw.sales")
    generate(GeneratorConfig(**SMALL), "incremental", landing)
    summary = run_ingestion(landing, loader)
    assert sorted(summary.loaded_files) == [
        "products_2025_12.csv",
        "sales_2025_12.csv",
        "sales_late_2025_12.csv",
    ]
    assert _count(loader, "raw.sales") > before


def test_bad_file_is_rejected_without_blocking_good_files(tmp_path, loader):
    landing = tmp_path / "landing"
    generate(GeneratorConfig(**SMALL), "initial", landing)
    (landing / "sales_broken.csv").write_text("transaction_id,amount\nT1,5\n")
    summary = run_ingestion(landing, loader)
    assert summary.status == "PARTIAL"
    assert summary.failed_files == ["sales_broken.csv"]
    status, error = loader.con.execute(
        "SELECT status, error_message FROM ops.ingestion_files WHERE file_name = 'sales_broken.csv'"
    ).fetchone()
    assert status == "REJECTED" and "header" in error
    run = loader.con.execute("SELECT status, files_failed FROM ops.ingestion_runs").fetchone()
    assert run == ("PARTIAL", 1)


def test_known_rejected_file_is_skipped_and_its_fix_is_loaded(tmp_path, loader):
    """A rejected file alerts once; later runs skip the same content until it is fixed."""
    landing = tmp_path / "landing"
    generate(GeneratorConfig(**SMALL), "initial", landing)
    broken = landing / "sales_extra.csv"
    broken.write_text("transaction_id,amount\nT1,5\n")
    assert run_ingestion(landing, loader).status == "PARTIAL"
    again = run_ingestion(landing, loader)
    assert again.status == "SUCCESS" and again.failed == 0
    header = (landing / "sales_2025_01.csv").read_text().splitlines()[0]
    row = (landing / "sales_2025_01.csv").read_text().splitlines()[1]
    broken.write_text(f"{header}\n{row.replace(row.split(',')[0], 'TFIX0001', 1)}\n")
    fixed = run_ingestion(landing, loader)
    assert fixed.loaded_files == ["sales_extra.csv"] and fixed.status == "SUCCESS"


def test_failed_load_rolls_back_and_can_be_retried(tmp_path, loader, monkeypatch):
    landing = tmp_path / "landing"
    generate(GeneratorConfig(**SMALL), "initial", landing)
    original = DuckDBLoader.load_file

    def flaky(self, entity, path, batch_id, record):
        if path.name == "sales_2025_02.csv":
            raise RuntimeError("simulated network error")
        return original(self, entity, path, batch_id, record)

    monkeypatch.setattr(DuckDBLoader, "load_file", flaky)
    first = run_ingestion(landing, loader)
    assert first.status == "PARTIAL" and first.failed_files == ["sales_2025_02.csv"]
    monkeypatch.setattr(DuckDBLoader, "load_file", original)
    retry = run_ingestion(landing, loader)
    assert retry.loaded_files == ["sales_2025_02.csv"]
    attempts = loader.con.execute(
        "SELECT attempts, status FROM ops.ingestion_files WHERE file_name = 'sales_2025_02.csv'"
    ).fetchone()
    assert attempts == (2, "LOADED")
