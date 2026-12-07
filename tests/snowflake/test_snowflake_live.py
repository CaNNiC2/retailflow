
"""Live checks against a real Snowflake account. Never run in CI.

They are skipped unless RETAILFLOW_SNOWFLAKE_TESTS=1 and the Snowflake variables from
.env.example are set, and the setup scripts in snowflake/ have been run. They only read
metadata and stage one file under a _tests/ prefix that they remove again, so RAW and
MARTS data stay untouched.

    RETAILFLOW_SNOWFLAKE_TESTS=1 pytest -m snowflake
"""

import os
import subprocess

import pytest
from dotenv import load_dotenv

from retailflow.config import PROJECT_ROOT, load_settings

pytestmark = [
    pytest.mark.snowflake,
    pytest.mark.skipif(
        os.environ.get("RETAILFLOW_SNOWFLAKE_TESTS") != "1",
        reason="Snowflake tests are opt-in: set RETAILFLOW_SNOWFLAKE_TESTS=1 and credentials",
    ),
]


@pytest.fixture(scope="module")
def sf():
    load_dotenv(PROJECT_ROOT / ".env", override=False)
    settings = load_settings(env={**os.environ, "RETAILFLOW_MODE": "snowflake"})
    return settings.snowflake


def _connect(sf, role):
    import snowflake.connector

    return snowflake.connector.connect(
        **sf.connect_kwargs(role),
        session_parameters={"QUERY_TAG": '{"app": "retailflow", "component": "tests"}'},
    )


def _rows(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


def test_loader_role_sees_raw_and_ops_objects(sf):
    with _connect(sf, sf.loader_role) as conn:
        raw = {r[1] for r in _rows(conn, f"SHOW TABLES IN SCHEMA {sf.database}.RAW")}
        ops = {r[1] for r in _rows(conn, f"SHOW TABLES IN SCHEMA {sf.database}.OPS")}
        stages = {r[1] for r in _rows(conn, f"SHOW STAGES IN SCHEMA {sf.database}.RAW")}

    assert {"STORES", "PRODUCTS", "CUSTOMERS", "SALES"} <= raw

    assert {
        "INGESTION_RUNS",
        "INGESTION_FILES",
        "PIPELINE_RUNS",
        "PIPELINE_LOCK",
    } <= ops

    # The loader must not see operational tables reserved for other roles.
    assert {"DBT_RUN_RESULTS", "QUARANTINE_CORRECTIONS"}.isdisjoint(ops)

    assert "LANDING_STAGE" in stages


def test_warehouse_is_cost_controlled(sf):
    # The analyst role has warehouse and resource monitor privileges.
    with _connect(sf, sf.analyst_role) as conn:
        cur = conn.cursor()
        cur.execute(f"SHOW WAREHOUSES LIKE '{sf.warehouse}'")
        row = dict(zip([d[0] for d in cur.description], cur.fetchone(), strict=False))

    assert row["size"].upper() in {"X-SMALL", "XSMALL"}
    assert 0 < int(row["auto_suspend"]) <= 60
    assert row["auto_resume"] == "true"
    assert row["resource_monitor"] == "RETAILFLOW_RM"


def test_analyst_role_cannot_read_raw(sf):
    """Least privilege: the dashboard role cannot read RAW data."""
    import snowflake.connector

    with _connect(sf, sf.analyst_role) as conn:
        _rows(conn, f"SELECT COUNT(*) FROM {sf.database}.OPS.INGESTION_RUNS")
        with pytest.raises(snowflake.connector.errors.ProgrammingError):
            _rows(conn, f"SELECT COUNT(*) FROM {sf.database}.RAW.SALES")


def test_put_and_read_from_landing_stage(sf, tmp_path):
    """PUT a file to the landing stage under a _tests/ prefix, read it back, then remove it."""
    csv = tmp_path / "stage_check.csv"
    csv.write_text("store_id,store_name\nS999,Test store\n")

    with _connect(sf, sf.loader_role) as conn:
        _rows(conn, f"USE SCHEMA {sf.database}.RAW")
        try:
            _rows(conn, f"PUT 'file://{csv.as_posix()}' @LANDING_STAGE/_tests/ OVERWRITE=TRUE")
            rows = _rows(
                conn,
                "SELECT $1, $2 FROM @LANDING_STAGE/_tests/ (FILE_FORMAT => 'CSV_FORMAT')",
            )
        finally:
            _rows(conn, "REMOVE @LANDING_STAGE/_tests/")

    assert rows == [("S999", "Test store")]


def test_dbt_can_connect_to_snowflake():
    load_dotenv(PROJECT_ROOT / ".env", override=False)

    env = {**os.environ, "DBT_PROFILES_DIR": str(PROJECT_ROOT / "dbt")}
    result = subprocess.run(
        ["dbt", "debug", "--target", "snowflake"],
        cwd=PROJECT_ROOT / "dbt",
        env=env,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stdout[-2000:]


# Least-privilege matrix: (role, statement, allowed). Every statement that writes touches
# zero rows (WHERE 1 = 0) or a probe table that is dropped again, so a grant that is too
# wide shows up as a test failure without changing any data.
ACCESS_MATRIX = [
    ("loader", "SELECT COUNT(*) FROM {db}.RAW.SALES", True),
    ("loader", "SELECT COUNT(*) FROM {db}.OPS.PIPELINE_RUNS", True),
    ("loader", "SELECT COUNT(*) FROM {db}.MARTS.FCT_SALES", False),
    ("loader", "DELETE FROM {db}.RAW.SALES WHERE 1 = 0", False),
    ("loader", "CREATE TABLE {db}.MARTS.ACCESS_PROBE (x INT)", False),
    ("transformer", "SELECT COUNT(*) FROM {db}.RAW.SALES", True),
    ("transformer", "INSERT INTO {db}.RAW.STORES SELECT * FROM {db}.RAW.STORES WHERE 1 = 0", False),
    ("transformer", "UPDATE {db}.OPS.PIPELINE_RUNS SET status = status WHERE 1 = 0", False),
    ("analyst", "SELECT COUNT(*) FROM {db}.MARTS.FCT_SALES", True),
    ("analyst", "SELECT COUNT(*) FROM {db}.OPS.INGESTION_RUNS", True),
    ("analyst", "SELECT COUNT(*) FROM {db}.RAW.SALES", False),
    ("analyst", "SELECT COUNT(*) FROM {db}.INTERMEDIATE.QUARANTINE_SALES", True),
    ("analyst", "SELECT COUNT(*) FROM {db}.INTERMEDIATE.INT_SALES_VALIDATED", False),
    ("analyst", "CREATE TABLE {db}.MARTS.ACCESS_PROBE (x INT)", False),
]


@pytest.mark.parametrize(("role", "statement", "allowed"), ACCESS_MATRIX)
def test_access_matrix(sf, role, statement, allowed):
    import snowflake.connector

    sql = statement.format(db=sf.database)

    with _connect(sf, getattr(sf, f"{role}_role")) as conn:
        succeeded = False
        try:
            _rows(conn, sql)
            succeeded = True
        except snowflake.connector.errors.ProgrammingError:
            succeeded = False
        finally:
            if "ACCESS_PROBE" in sql and succeeded:
                # A role that could create the probe owns it, so it can drop it too.
                _rows(conn, f"DROP TABLE IF EXISTS {sf.database}.MARTS.ACCESS_PROBE")

    assert succeeded is allowed, f"{role} {'could not' if allowed else 'could'} run: {sql}"
