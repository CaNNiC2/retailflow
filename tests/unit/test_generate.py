import csv
import hashlib

import pytest

from retailflow.generate import GeneratorConfig, generate
from retailflow.schemas import SOURCE_COLUMNS

SMALL = dict(transactions=3_000, customers=300, products=60, stores=5)


def _read(path):
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _digest(paths):
    h = hashlib.sha256()
    for p in sorted(paths):
        h.update(p.name.encode())
        h.update(p.read_bytes())
    return h.hexdigest()


def test_same_seed_produces_identical_files(tmp_path):
    a, _ = generate(GeneratorConfig(seed=7, **SMALL), "all", tmp_path / "a")
    b, _ = generate(GeneratorConfig(seed=7, **SMALL), "all", tmp_path / "b")
    c, _ = generate(GeneratorConfig(seed=8, **SMALL), "all", tmp_path / "c")
    assert _digest(a) == _digest(b)
    assert _digest(a) != _digest(c)


def test_default_volumes_match_spec(tmp_path):
    written, manifest = generate(GeneratorConfig(), "all", tmp_path)
    by_name = {p.name: p for p in written}
    assert len(_read(by_name["stores.csv"])) == 25
    assert len(_read(by_name["products.csv"])) == 500
    assert len(_read(by_name["customers.csv"])) == 5_000
    sales_rows = [r for p in written if p.name.startswith("sales") for r in _read(p)]
    assert len({r["transaction_id"] for r in sales_rows}) == 50_000
    assert len(sales_rows) == manifest.raw_sales_rows == 50_000 + manifest.duplicates_injected
    months = {p.name for p in written if p.name.startswith("sales_2")}
    assert len(months) == 12


def test_files_have_expected_headers(tmp_path):
    written, _ = generate(GeneratorConfig(**SMALL), "all", tmp_path)
    for path in written:
        entity = "sales" if path.name.startswith("sales") else path.stem
        with path.open() as fh:
            assert next(csv.reader(fh)) == SOURCE_COLUMNS[entity]


def test_manifest_counts_match_injected_issues(tmp_path):
    written, m = generate(GeneratorConfig(seed=3, **SMALL), "all", tmp_path)
    sales = [r for p in written if p.name.startswith("sales") for r in _read(p)]
    unique = {r["transaction_id"]: r for r in sales}.values()
    product_ids = {r["product_id"] for r in _read(tmp_path / "products.csv")}

    def bad_quantity(r):
        return not r["quantity"].isdigit() or int(r["quantity"]) <= 0

    def bad_price(r):
        try:
            return float(r["unit_price"].lstrip("$")) < 0
        except ValueError:
            return True

    assert sum(bad_quantity(r) for r in unique) == m.invalid_quantity
    assert sum(r["product_id"] not in product_ids for r in unique) == m.invalid_product_reference
    assert sum(bad_price(r) for r in unique) == m.invalid_unit_price
    assert sum(r["customer_id"] == "" for r in unique) == m.guest_checkouts
    assert m.duplicates_injected > 0 and m.late_arriving > 0


def test_releases_split_initial_and_incremental(tmp_path):
    initial, m = generate(GeneratorConfig(**SMALL), "initial", tmp_path / "i")
    incremental, _ = generate(GeneratorConfig(**SMALL), "incremental", tmp_path / "n")
    names_i = {p.name for p in initial}
    names_n = {p.name for p in incremental}
    assert {"stores.csv", "products.csv", "customers.csv"} <= names_i
    assert names_n == {"sales_2025_12.csv", "sales_late_2025_12.csv"}
    assert not names_i & names_n
    late = _read(tmp_path / "n" / "sales_late_2025_12.csv")
    assert len({r["transaction_id"] for r in late}) == m.late_arriving
    assert all(not r["transaction_ts"].startswith("2025-12") for r in late)


def test_rejects_invalid_config():
    with pytest.raises(ValueError):
        GeneratorConfig(transactions=0).validate()
    with pytest.raises(ValueError):
        GeneratorConfig(duplicate_rate=1.5).validate()
