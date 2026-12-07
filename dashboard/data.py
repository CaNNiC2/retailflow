"""Data access for the dashboard. Reads only dbt marts and OPS tables; no business logic here.

Demo mode opens the local DuckDB file read-only. Snowflake mode connects with the
RETAILFLOW_ANALYST role, which can only read MARTS and OPS (plus limited monitoring).
"""

from __future__ import annotations

import json

import pandas as pd
import streamlit as st

from retailflow.config import load_settings

SETTINGS = load_settings()
WAREHOUSE = SETTINGS.snowflake.warehouse if SETTINGS.snowflake else None


@st.cache_resource
def _snowflake_connection():
    import snowflake.connector

    sf = SETTINGS.snowflake
    return snowflake.connector.connect(
        **sf.connect_kwargs(sf.analyst_role),
        session_parameters={
            "QUERY_TAG": json.dumps({"app": "retailflow", "component": "dashboard"}),
            "TIMEZONE": "UTC",
        },
    )


@st.cache_data(ttl=300, show_spinner=False)
def query(sql: str) -> pd.DataFrame:
    """Run a read-only query and return a DataFrame with lower-case column names."""
    if SETTINGS.is_demo:
        import duckdb

        if not SETTINGS.duckdb_path.exists():
            raise FileNotFoundError(
                f"{SETTINGS.duckdb_path} not found. Run the demo pipeline first (see README)."
            )
        con = duckdb.connect(str(SETTINGS.duckdb_path), read_only=True)
        try:
            df = con.execute(sql).df()
        finally:
            con.close()
    else:
        cur = _snowflake_connection().cursor()
        cur.execute(sql)
        df = cur.fetch_pandas_all() if cur.description else pd.DataFrame()
    df.columns = [c.lower() for c in df.columns]
    return df


@st.cache_data(ttl=300, show_spinner=False)
def show(command: str) -> pd.DataFrame:
    """Run a Snowflake SHOW command (Snowflake mode only)."""
    cur = _snowflake_connection().cursor()
    cur.execute(command)
    df = pd.DataFrame(cur.fetchall(), columns=[d[0].lower() for d in cur.description])
    return df


def mode_banner() -> None:
    if SETTINGS.is_demo:
        st.sidebar.warning(
            "**Demo mode** · local DuckDB file built from synthetic data. "
            "Snowflake-only metrics (credits, warehouse, query history) are not shown."
        )
    else:
        st.sidebar.success(f"**Snowflake mode** · warehouse {WAREHOUSE}")
