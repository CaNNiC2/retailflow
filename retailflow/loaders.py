"""Warehouse loaders. Both expose the same small interface used by retailflow.ingest.

- SnowflakeLoader: production path. PUT to an internal stage, COPY INTO (bulk load),
  MERGE into the file ledger, all tagged with QUERY_TAG for cost/performance tracking.
- DuckDBLoader: local demo path with the same tables and the same semantics, so the whole
  pipeline can be exercised without a Snowflake account.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from retailflow.config import SnowflakeConfig
from retailflow.schemas import METADATA_COLUMNS, SOURCE_COLUMNS


def utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


class Loader(Protocol):
    mode: str

    def start_run(self, run_id: str) -> None: ...
    def finish_run(self, run_id: str, status: str, counts: dict, error: str | None) -> None: ...
    def is_file_loaded(self, checksum: str) -> bool: ...
    def load_file(self, entity: str, path: Path, batch_id: str, record: dict) -> int: ...
    def record_file(self, record: dict) -> None: ...
    def close(self) -> None: ...


# Ledger upsert shared by both warehouses (DuckDB supports MERGE too).
MERGE_FILE_SQL = """
MERGE INTO ops.ingestion_files t
USING (SELECT {p} AS checksum, {p} AS file_name, {p} AS entity, {p} AS run_id, {p} AS batch_id,
              {p} AS status, {p} AS rows_in_file, {p} AS rows_loaded, {p} AS error_message,
              {p} AS updated_at) s
ON t.checksum = s.checksum
WHEN MATCHED THEN UPDATE SET
  file_name = s.file_name, run_id = s.run_id, batch_id = s.batch_id, status = s.status,
  rows_in_file = s.rows_in_file, rows_loaded = s.rows_loaded, attempts = t.attempts + 1,
  error_message = s.error_message, updated_at = s.updated_at
WHEN NOT MATCHED THEN INSERT
  (checksum, file_name, entity, run_id, batch_id, status, rows_in_file, rows_loaded, attempts,
   error_message, updated_at)
VALUES (s.checksum, s.file_name, s.entity, s.run_id, s.batch_id, s.status, s.rows_in_file,
        s.rows_loaded, 1, s.error_message, s.updated_at)
"""
RECORD_KEYS = [
    "checksum",
    "file_name",
    "entity",
    "run_id",
    "batch_id",
    "status",
    "rows_in_file",
    "rows_loaded",
    "error_message",
]


def _record_params(record: dict) -> list:
    return [record.get(k) for k in RECORD_KEYS] + [utcnow()]


class DuckDBLoader:
    mode = "demo"

    def __init__(self, db_path: Path):
        import duckdb

        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(db_path))
        self._create_objects()

    def _create_objects(self) -> None:
        c = self.con
        c.execute("CREATE SCHEMA IF NOT EXISTS raw")
        c.execute("CREATE SCHEMA IF NOT EXISTS ops")
        for entity, cols in SOURCE_COLUMNS.items():
            col_sql = ", ".join(f"{col} VARCHAR" for col in cols)
            c.execute(
                f"CREATE TABLE IF NOT EXISTS raw.{entity} ({col_sql}, _batch_id VARCHAR, "
                "_source_file VARCHAR, _source_row BIGINT, _loaded_at TIMESTAMP)"
            )
        c.execute("""CREATE TABLE IF NOT EXISTS ops.ingestion_runs (
            run_id VARCHAR NOT NULL, mode VARCHAR, started_at TIMESTAMP, finished_at TIMESTAMP,
            status VARCHAR, files_seen INTEGER, files_loaded INTEGER, files_skipped INTEGER,
            files_failed INTEGER, rows_loaded BIGINT, error_message VARCHAR)""")
        c.execute("""CREATE TABLE IF NOT EXISTS ops.ingestion_files (
            checksum VARCHAR NOT NULL, file_name VARCHAR, entity VARCHAR, run_id VARCHAR,
            batch_id VARCHAR, status VARCHAR, rows_in_file BIGINT, rows_loaded BIGINT,
            attempts INTEGER, error_message VARCHAR, updated_at TIMESTAMP)""")
        c.execute("""CREATE TABLE IF NOT EXISTS ops.dbt_run_results (
            invocation_id VARCHAR, generated_at TIMESTAMP, node_id VARCHAR, resource_type VARCHAR,
            node_name VARCHAR, status VARCHAR, failures INTEGER, execution_time_s DOUBLE,
            message VARCHAR)""")

    def start_run(self, run_id: str) -> None:
        self.con.execute(
            "INSERT INTO ops.ingestion_runs (run_id, mode, started_at, status) VALUES (?, ?, ?, ?)",
            [run_id, self.mode, utcnow(), "RUNNING"],
        )

    def finish_run(self, run_id: str, status: str, counts: dict, error: str | None) -> None:
        self.con.execute(
            """UPDATE ops.ingestion_runs SET finished_at = ?, status = ?, files_seen = ?,
               files_loaded = ?, files_skipped = ?, files_failed = ?, rows_loaded = ?,
               error_message = ? WHERE run_id = ?""",
            [
                utcnow(),
                status,
                counts["seen"],
                counts["loaded"],
                counts["skipped"],
                counts["failed"],
                counts["rows"],
                error,
                run_id,
            ],
        )

    def is_file_loaded(self, checksum: str) -> bool:
        row = self.con.execute(
            "SELECT 1 FROM ops.ingestion_files WHERE checksum = ? AND status = 'LOADED'",
            [checksum],
        ).fetchone()
        return row is not None

    def load_file(self, entity: str, path: Path, batch_id: str, record: dict) -> int:
        """Bulk-load one CSV and record it in the ledger in a single transaction."""
        cols = ", ".join(SOURCE_COLUMNS[entity])
        target_cols = cols + ", " + ", ".join(METADATA_COLUMNS)
        self.con.execute("BEGIN TRANSACTION")
        try:
            # row_number() over () follows file order for a single-file scan; it plays the role
            # of Snowflake's METADATA$FILE_ROW_NUMBER.
            self.con.execute(
                f"""INSERT INTO raw.{entity} ({target_cols})
                    SELECT {cols}, ?, ?, row_number() OVER (), ?
                    FROM read_csv(?, header = true, all_varchar = true)""",
                [batch_id, path.name, utcnow(), str(path)],
            )
            rows = self.con.execute(
                f"SELECT count(*) FROM raw.{entity} WHERE _batch_id = ?", [batch_id]
            ).fetchone()[0]
            if rows != record["rows_in_file"]:
                raise RuntimeError(
                    f"row count mismatch: file={record['rows_in_file']} loaded={rows}"
                )
            self.con.execute(
                MERGE_FILE_SQL.format(p="?"),
                _record_params(record | {"rows_loaded": rows, "status": "LOADED"}),
            )
            self.con.execute("COMMIT")
        except Exception:
            self.con.execute("ROLLBACK")
            raise
        return rows

    def record_file(self, record: dict) -> None:
        self.con.execute(MERGE_FILE_SQL.format(p="?"), _record_params(record))

    def close(self) -> None:
        self.con.close()


class SnowflakeLoader:
    """Loads files into Snowflake. Requires a real account; see docs/snowflake-setup.md."""

    mode = "snowflake"

    def __init__(self, config: SnowflakeConfig, run_id: str):
        import snowflake.connector

        query_tag = json.dumps({"app": "retailflow", "component": "ingestion", "run_id": run_id})
        self.conn = snowflake.connector.connect(
            **config.connect_kwargs(config.loader_role),
            schema="RAW",
            autocommit=True,
            session_parameters={"QUERY_TAG": query_tag, "TIMEZONE": "UTC"},
        )

    def _execute(self, sql: str, params: list | None = None):
        cur = self.conn.cursor()
        cur.execute(sql, params)
        return cur

    def start_run(self, run_id: str) -> None:
        self._execute(
            "INSERT INTO OPS.INGESTION_RUNS (run_id, mode, started_at, status) "
            "VALUES (%s, %s, %s, %s)",
            [run_id, self.mode, utcnow(), "RUNNING"],
        )

    def finish_run(self, run_id: str, status: str, counts: dict, error: str | None) -> None:
        self._execute(
            """UPDATE OPS.INGESTION_RUNS SET finished_at = %s, status = %s, files_seen = %s,
               files_loaded = %s, files_skipped = %s, files_failed = %s, rows_loaded = %s,
               error_message = %s WHERE run_id = %s""",
            [
                utcnow(),
                status,
                counts["seen"],
                counts["loaded"],
                counts["skipped"],
                counts["failed"],
                counts["rows"],
                error,
                run_id,
            ],
        )

    def is_file_loaded(self, checksum: str) -> bool:
        cur = self._execute(
            "SELECT 1 FROM OPS.INGESTION_FILES WHERE checksum = %s AND status = 'LOADED'",
            [checksum],
        )
        return cur.fetchone() is not None

    def load_file(self, entity: str, path: Path, batch_id: str, record: dict) -> int:
        # Stage path is keyed by checksum, so a retried file lands in the same place and
        # COPY's own load metadata would also refuse to load it twice.
        stage_path = f"@RAW.LANDING_STAGE/{entity}/{record['checksum'][:16]}"
        self._execute(
            f"PUT 'file://{path.resolve().as_posix()}' {stage_path} "
            "AUTO_COMPRESS = TRUE OVERWRITE = TRUE"
        )
        cols = SOURCE_COLUMNS[entity]
        positional = ", ".join(f"${i}" for i in range(1, len(cols) + 1))
        # batch_id is a UUID we generated and the file name passed SAFE_FILENAME validation,
        # so inlining them as literals is safe (COPY transforms do not accept bind variables).
        copy_sql = f"""
            COPY INTO RAW.{entity.upper()} ({", ".join(cols)}, {", ".join(METADATA_COLUMNS)})
            FROM (
              SELECT {positional}, '{batch_id}', '{path.name}', METADATA$FILE_ROW_NUMBER,
                     CURRENT_TIMESTAMP()::TIMESTAMP_NTZ
              FROM {stage_path}/
            )
            FILE_FORMAT = (FORMAT_NAME = 'RAW.CSV_FORMAT')
            ON_ERROR = 'ABORT_STATEMENT'"""
        self._execute("BEGIN")
        try:
            cur = self._execute(copy_sql)
            columns = [d[0].lower() for d in cur.description]
            results = [dict(zip(columns, row, strict=False)) for row in cur.fetchall()]
            rows = sum(int(r.get("rows_loaded") or 0) for r in results)
            if rows != record["rows_in_file"]:
                raise RuntimeError(
                    f"row count mismatch: file={record['rows_in_file']} "
                    f"loaded={rows} copy_result={results}"
                )
            self._execute(
                MERGE_FILE_SQL.format(p="%s"),
                _record_params(record | {"rows_loaded": rows, "status": "LOADED"}),
            )
            self._execute("COMMIT")
        except Exception:
            self._execute("ROLLBACK")
            raise
        return rows

    def record_file(self, record: dict) -> None:
        self._execute(MERGE_FILE_SQL.format(p="%s"), _record_params(record))

    def close(self) -> None:
        self.conn.close()
