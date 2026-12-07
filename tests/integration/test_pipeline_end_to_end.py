"""Local end-to-end test in demo mode: generator -> ingestion -> dbt build (DuckDB).

Proves that every intentionally corrupted record injected by the generator is detected and
handled by dbt (removed as duplicate or quarantined with a reason), that incremental runs
pick up late-arriving data, and that re-running is idempotent. Takes ~30 s.
"""

import duckdb
import pytest

from retailflow.config import load_settings
from retailflow.generate import GeneratorConfig, generate
from retailflow.pipeline import run_pipeline

pytestmark = pytest.mark.integration
CONFIG = GeneratorConfig(seed=11, transactions=4_000, customers=400, products=80, stores=6)


@pytest.fixture(scope="module")
def demo(tmp_path_factory):
    root = tmp_path_factory.mktemp("e2e")
    settings = load_settings(
        env={
            "RETAILFLOW_MODE": "demo",
            "RETAILFLOW_LANDING_DIR": str(root / "landing"),
            "RETAILFLOW_DUCKDB_PATH": str(root / "retailflow.duckdb"),
        }
    )
    return settings, root / "target"


def _query(settings, sql):
    con = duckdb.connect(str(settings.duckdb_path), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _dq(settings):
    return dict(
        _query(settings, "select measure, record_count from marts.mart_data_quality_summary")
    )


def test_initial_then_incremental_run(demo):
    settings, target = demo
    _, manifest = generate(CONFIG, "initial", settings.landing_dir)
    assert run_pipeline(settings, target_path=target) == 0
    valid_after_initial = _dq(settings)["valid_rows_in_fct"]

    generate(CONFIG, "incremental", settings.landing_dir)
    assert run_pipeline(settings, target_path=target) == 0
    dq = _dq(settings)

    # Every injected issue is detected: counts match the generator's manifest exactly.
    assert dq["raw_rows"] == manifest.raw_sales_rows
    assert dq["duplicate_rows_removed"] == manifest.duplicates_injected
    assert dq["quarantined_invalid_quantity"] == manifest.invalid_quantity
    assert dq["quarantined_unknown_product"] == manifest.invalid_product_reference
    assert dq["quarantined_invalid_unit_price"] == manifest.invalid_unit_price
    assert dq["quarantined_rows"] == manifest.expected_quarantined
    assert dq["valid_rows_in_fct"] == manifest.unique_transactions - manifest.expected_quarantined
    assert dq["valid_rows_in_fct"] > valid_after_initial


def test_late_arrivals_land_in_their_original_month(demo):
    settings, _ = demo
    rows = _query(
        settings,
        """
        select count(*), max(date_day) from marts.fct_sales
        where _source_file like 'sales_late_%'""",
    )
    count, latest = rows[0]
    assert count > 0
    assert latest.month < 12  # old transactions, delivered in the December release


def test_rerun_is_idempotent(demo):
    settings, target = demo
    before = _query(settings, "select count(*), sum(net_revenue) from marts.fct_sales")
    assert run_pipeline(settings, target_path=target) == 0  # no new files
    after = _query(settings, "select count(*), sum(net_revenue) from marts.fct_sales")
    assert before == after


def test_dbt_results_are_recorded(demo):
    settings, _ = demo
    rows = dict(
        _query(
            settings,
            """
        select status, count(*) from ops.dbt_run_results
        where resource_type in ('test', 'unit_test') group by 1""",
        )
    )
    assert rows.get("fail", 0) == 0 and rows.get("error", 0) == 0
    assert rows["pass"] > 50
    assert rows["warn"] > 0  # source tests flag the raw duplicates and bad spellings


def test_valid_transaction_resent_with_bad_data_moves_to_quarantine(demo):
    """Latest delivery wins: a re-sent copy with an invalid quantity replaces the valid row.

    The transaction must leave fct_sales and appear in quarantine, never be in both.
    """
    settings, target = demo
    (tx_id, ts, store, customer, product, price, discount, payment) = _query(
        settings,
        """select transaction_id, strftime(transaction_ts, '%Y-%m-%d %H:%M:%S'), store_id,
                  customer_id, product_id, unit_price, discount_pct, payment_method
           from marts.fct_sales order by transaction_id limit 1""",
    )[0]
    resend = settings.landing_dir / "sales_resend_invalid.csv"
    resend.write_text(
        "transaction_id,transaction_ts,store_id,customer_id,product_id,quantity,unit_price,"
        f"discount_pct,payment_method\n{tx_id},{ts},{store},{customer},{product},-3,{price},"
        f"{discount},{payment}\n"
    )
    assert run_pipeline(settings, target_path=target) == 0
    in_fct = _query(
        settings, f"select count(*) from marts.fct_sales where transaction_id = '{tx_id}'"
    )
    quarantined = _query(
        settings,
        f"select dq_issue from intermediate.quarantine_sales where transaction_id = '{tx_id}'",
    )
    assert in_fct == [(0,)]
    assert quarantined == [("invalid_quantity",)]
    dq = _dq(settings)
    assert dq["raw_rows"] == (
        dq["duplicate_rows_removed"] + dq["quarantined_rows"] + dq["valid_rows_in_fct"]
    )


def test_scd2_history_and_snapshot_record_the_product_changes(demo):
    """The December product file adds a second version for each changed product: the dated
    SCD2 dimension shows it, sales use the version in effect, and the snapshot saw it too."""
    settings, _ = demo
    changed = _query(
        settings,
        "select count(distinct product_id) from marts.dim_products_history "
        "where version_number = 2",
    )[0][0]
    assert changed > 0
    current = _query(
        settings,
        "select count(*), count(distinct product_id) from marts.dim_products_history "
        "where is_current",
    )[0]
    assert current[0] == current[1]  # exactly one current version per product
    wrong_version = _query(
        settings,
        """select count(*) from marts.fct_sales f
           join marts.dim_products_history h on h.product_version_key = f.product_version_key
           where f.date_day < h.valid_from or f.date_day >= h.valid_to""",
    )[0][0]
    assert wrong_version == 0
    closed = _query(
        settings,
        "select count(*) from snapshots.products_snapshot where dbt_valid_to is not null",
    )[0][0]
    assert closed == changed


@pytest.mark.parametrize(
    "page",
    ["business_overview", "data_quality", "pipeline_operations", "product_history", "lineage"],
)
def test_dashboard_pages_render(demo, monkeypatch, page):
    """Each dashboard page runs against the built marts without raising an exception."""
    import sys

    from streamlit.testing.v1 import AppTest

    settings, target = demo
    if not settings.duckdb_path.exists():
        pytest.skip("run together with test_initial_then_incremental_run, which builds the data")
    monkeypatch.setenv("RETAILFLOW_MODE", "demo")
    monkeypatch.setenv("DBT_TARGET_PATH", str(target))
    monkeypatch.setenv("RETAILFLOW_DUCKDB_PATH", str(settings.duckdb_path))
    sys.modules.pop("dashboard.data", None)  # re-read settings for this database
    app = AppTest.from_file(f"../../dashboard/views/{page}.py", default_timeout=60).run()
    assert not app.exception, [e.value for e in app.exception]
    assert app.metric, "page rendered no KPIs"
