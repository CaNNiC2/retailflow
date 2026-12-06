"""Small connection helper for pipeline metadata (OPS) reads and writes.

One interface for both modes so the pipeline code is written once:
- SQL uses `?` placeholders (DuckDB natively; Snowflake via paramstyle="qmark").
- Demo mode opens the DuckDB file and creates the RAW and OPS tables if missing.
  On Snowflake those objects come from snowflake/02_raw_and_ops_objects.sql instead.

Connections are short-lived on purpose: DuckDB allows one writer per file, so the pipeline
must not hold a connection open while dbt runs.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

from retailflow.config import Settings
from retailflow.schemas import SOURCE_COLUMNS


def utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


# DuckDB versions of the objects in snowflake/02_raw_and_ops_objects.sql.
OPS_TABLES_DDL = [
    """CREATE TABLE IF NOT EXISTS ops.ingestion_runs (
        run_id VARCHAR NOT NULL, mode VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP,
        status VARCHAR, files_seen INTEGER, files_loaded INTEGER, files_skipped INTEGER,
        files_failed INTEGER, rows_loaded BIGINT, error_message VARCHAR)""",
    """CREATE TABLE IF NOT EXISTS ops.ingestion_files (
        checksum VARCHAR NOT NULL, file_name VARCHAR, entity VARCHAR, run_id VARCHAR,
        batch_id VARCHAR, status VARCHAR, rows_in_file BIGINT, rows_loaded BIGINT,
        attempts INTEGER, error_message VARCHAR, updated_at TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS ops.dbt_run_results (
        invocation_id VARCHAR, generated_at TIMESTAMP, node_id VARCHAR, resource_type VARCHAR,
        node_name VARCHAR, status VARCHAR, failures INTEGER, execution_time_s DOUBLE,
        message VARCHAR)""",
    """CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
        run_id VARCHAR NOT NULL, mode VARCHAR, triggered_by VARCHAR, status VARCHAR,
        started_at TIMESTAMP, finished_at TIMESTAMP, duration_s DOUBLE,
        ingestion_status VARCHAR, files_loaded INTEGER, rows_loaded BIGINT,
        dbt_build_rc INTEGER, freshness_rc INTEGER, dbt_attempts INTEGER,
        failed_step VARCHAR, error_message VARCHAR)""",
    """CREATE TABLE IF NOT EXISTS ops.pipeline_lock (
        lock_name VARCHAR NOT NULL, run_id VARCHAR, acquired_at TIMESTAMP)""",
    """CREATE TABLE IF NOT EXISTS ops.quarantine_corrections (
        correction_id VARCHAR NOT NULL, transaction_id VARCHAR NOT NULL,
        original_issue VARCHAR, original_source_file VARCHAR, correction_file VARCHAR,
        reason VARCHAR, corrected_by VARCHAR, submitted_at TIMESTAMP)""",
]


def ensure_duckdb_objects(con) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    con.execute("CREATE SCHEMA IF NOT EXISTS ops")
    for entity, cols in SOURCE_COLUMNS.items():
        col_sql = ", ".join(f"{col} VARCHAR" for col in cols)
        con.execute(
            f"CREATE TABLE IF NOT EXISTS raw.{entity} ({col_sql}, _batch_id VARCHAR, "
            "_source_file VARCHAR, _source_row BIGINT, _loaded_at TIMESTAMP)"
        )
    for ddl in OPS_TABLES_DDL:
        con.execute(ddl)


class Warehouse:
    """A connection to the demo DuckDB file or to Snowflake with one of the pipeline roles."""

    def __init__(self, settings: Settings, role: str = "loader", component: str = "pipeline"):
        self.is_demo = settings.is_demo
        if self.is_demo:
            import duckdb

            settings.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
            self.con = duckdb.connect(str(settings.duckdb_path))
            ensure_duckdb_objects(self.con)
        else:
            import snowflake.connector

            sf = settings.snowflake
            role_name = {
                "loader": sf.loader_role,
                "transformer": sf.transformer_role,
                "analyst": sf.analyst_role,
            }[role]
            self.con = snowflake.connector.connect(
                **sf.connect_kwargs(role_name),
                paramstyle="qmark",
                session_parameters={
                    "QUERY_TAG": json.dumps({"app": "retailflow", "component": component}),
                    "TIMEZONE": "UTC",
                },
            )

    def execute(self, sql: str, params: list | tuple | None = None):
        cur = self.con.cursor()
        cur.execute(sql, params) if params is not None else cur.execute(sql)
        return cur

    def executemany(self, sql: str, rows: list) -> None:
        self.con.cursor().executemany(sql, rows)

    def fetchall(self, sql: str, params: list | tuple | None = None) -> list[tuple]:
        return self.execute(sql, params).fetchall()

    def close(self) -> None:
        self.con.close()

    def __enter__(self) -> Warehouse:
        return self

    def __exit__(self, *exc) -> None:
        self.close()
