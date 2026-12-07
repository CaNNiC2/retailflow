"""Persist dbt results (run_results.json / sources.json) into OPS.DBT_RUN_RESULTS.

Keeping test outcomes in the warehouse gives a history of data quality over time, which the
dashboard and monitoring queries read. Usage: python -m retailflow.dbt_results
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path

from retailflow.config import PROJECT_ROOT, Settings, load_settings
from retailflow.warehouse import Warehouse

COLUMNS = [
    "invocation_id",
    "generated_at",
    "node_id",
    "resource_type",
    "node_name",
    "status",
    "failures",
    "execution_time_s",
    "message",
]


def node_name(unique_id: str) -> str:
    """Readable name from a dbt unique_id.

    Generic tests end in a hash (test.pkg.unique_fct_sales_transaction_id.5f2a1c), so the
    name is the third part; sources keep their source name (source.pkg.raw.sales -> raw.sales).
    """
    parts = unique_id.split(".")
    if parts[0] == "test":
        return parts[2]
    if parts[0] == "source":
        return ".".join(parts[2:])
    return parts[-1]


def parse_results(path: Path) -> list[tuple]:
    """Flatten a dbt run_results.json or sources.json file into rows for DBT_RUN_RESULTS."""
    data = json.loads(path.read_text())
    meta = data["metadata"]
    generated_at = datetime.fromisoformat(meta["generated_at"].replace("Z", "+00:00"))
    generated_at = generated_at.replace(tzinfo=None)
    freshness = path.name == "sources.json"
    rows = []
    for result in data["results"]:
        unique_id = result["unique_id"]
        resource_type = "source_freshness" if freshness else unique_id.split(".")[0]
        if freshness:
            age = result.get("max_loaded_at_time_ago_in_s")
            message = f"max_loaded_at {age:.0f}s ago" if age is not None else result.get("error")
        else:
            message = result.get("message")
        rows.append(
            (
                meta["invocation_id"],
                generated_at,
                unique_id,
                resource_type,
                node_name(unique_id),
                result["status"],
                result.get("failures"),
                round(float(result.get("execution_time") or 0), 3),
                (message or "")[:1000],
            )
        )
    return rows


def store_results(settings: Settings, rows: list[tuple]) -> int:
    """Append parsed results to OPS.DBT_RUN_RESULTS (transformer role on Snowflake)."""
    if not rows:
        return 0
    placeholders = ", ".join(["?"] * len(COLUMNS))
    sql = f"INSERT INTO ops.dbt_run_results ({', '.join(COLUMNS)}) VALUES ({placeholders})"
    with Warehouse(settings, role="transformer", component="dbt_results") as wh:
        wh.executemany(sql, rows)
    return len(rows)


def problems(path: Path) -> list[dict]:
    """Nodes that errored or failed in a run_results.json, for run history and alerts."""
    if not path.exists():
        return []
    data = json.loads(path.read_text())
    return [
        {
            "node": node_name(r["unique_id"]),
            "status": r["status"],
            "message": (r.get("message") or "")[:300],
        }
        for r in data["results"]
        if r["status"] in ("error", "fail", "runtime error")
    ]


def main() -> None:
    settings = load_settings()
    target = Path(os.environ.get("DBT_TARGET_PATH", PROJECT_ROOT / "dbt" / "target"))
    total = 0
    for name in ("sources.json", "run_results.json"):
        if (target / name).exists():
            total += store_results(settings, parse_results(target / name))
    print(f"[{settings.mode}] stored {total} dbt result rows")


if __name__ == "__main__":
    main()
