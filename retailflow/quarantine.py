"""Quarantine recovery: inspect rejected transactions, submit corrections, keep an audit trail.

Flow (nothing is edited in place, so the history of every record stays in RAW):

    python -m retailflow.quarantine list                       # what is quarantined and why
    python -m retailflow.quarantine export --out fixes.csv     # editable copy of the records
    # edit values in fixes.csv and fill in correction_reason for each row you fix
    python -m retailflow.quarantine apply fixes.csv --by "Jane Doe"
    python -m retailflow.pipeline                              # loads the correction file

`apply` checks every row first and writes nothing if any row is wrong (all or nothing). It then
records one audit row per transaction in OPS.QUARANTINE_CORRECTIONS and drops a
sales_correction_<timestamp>.csv file in the landing folder. The normal pipeline loads it; the
correction is the latest copy of the transaction, so deduplication picks it ("latest delivery
wins") and the transaction moves from quarantine to fct_sales exactly once.

Reads use the transformer role on Snowflake (RAW, STAGING and INTERMEDIATE access).
"""

from __future__ import annotations

import argparse
import csv
import sys
import uuid
from datetime import datetime
from pathlib import Path

from retailflow.config import Settings, load_settings
from retailflow.schemas import SOURCE_COLUMNS
from retailflow.warehouse import Warehouse, utcnow

SALES_COLUMNS = SOURCE_COLUMNS["sales"]
EXPORT_COLUMNS = [*SALES_COLUMNS, "dq_issue", "correction_reason"]
CORRECTION_PREFIX = "sales_correction_"

# The record as it was delivered (raw values), for every transaction currently quarantined.
QUARANTINED_SQL = f"""
SELECT {", ".join(f"r.{c}" for c in SALES_COLUMNS)}, v.dq_issue, v._source_file
FROM intermediate.int_sales_validated v
JOIN raw.sales r
  ON r._batch_id = v._batch_id AND r._source_row = v._source_row
WHERE NOT v.is_valid
"""


def quarantined(wh: Warehouse, issue: str | None = None) -> list[dict]:
    sql = QUARANTINED_SQL + (" AND v.dq_issue = ?" if issue else "") + " ORDER BY 1"
    rows = wh.fetchall(sql, [issue] if issue else [])
    return [dict(zip([*SALES_COLUMNS, "dq_issue", "source_file"], r, strict=True)) for r in rows]


def pending_corrections(wh: Warehouse) -> set[str]:
    """Transactions with a submitted correction whose file has not been loaded yet."""
    rows = wh.fetchall(
        """SELECT c.transaction_id FROM ops.quarantine_corrections c
           WHERE NOT EXISTS (SELECT 1 FROM ops.ingestion_files f
                             WHERE f.file_name = c.correction_file AND f.status = 'LOADED')"""
    )
    return {r[0] for r in rows}


# The formats stg_sales accepts (see the parse_timestamp macro).
TIMESTAMP_FORMATS = ("%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M", "%Y-%m-%dT%H:%M:%S")


def _parses_as_timestamp(value: str) -> bool:
    for fmt in TIMESTAMP_FORMATS:
        try:
            datetime.strptime(value, fmt)
            return True
        except ValueError:
            continue
    return False


def check_row(row: dict, products: set[str], stores: set[str]) -> list[str]:
    """Same rules as int_sales_validated, so a correction is known to pass before it is sent."""
    errors = []
    if not _parses_as_timestamp(row["transaction_ts"].strip()):
        errors.append("transaction_ts must be YYYY-MM-DD HH:MM:SS")
    try:
        if int(row["quantity"]) <= 0:
            errors.append("quantity must be > 0")
    except ValueError:
        errors.append("quantity must be a whole number")
    try:
        if float(row["unit_price"]) <= 0:
            errors.append("unit_price must be > 0")
    except ValueError:
        errors.append("unit_price must be a number")
    try:
        if not 0 <= float(row["discount_pct"] or 0) < 1:
            errors.append("discount_pct must be between 0 and 1")
    except ValueError:
        errors.append("discount_pct must be a number")
    if row["product_id"].strip().upper() not in products:
        errors.append(f"unknown product_id {row['product_id']}")
    if row["store_id"].strip().upper() not in stores:
        errors.append(f"unknown store_id {row['store_id']}")
    if not (row.get("correction_reason") or "").strip():
        errors.append("correction_reason is required")
    return errors


def read_corrections(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = [
            c for c in [*SALES_COLUMNS, "correction_reason"] if c not in (reader.fieldnames or [])
        ]
        if missing:
            raise ValueError(f"{path.name} is missing columns: {missing}")
        return [row for row in reader if any((v or "").strip() for v in row.values())]


def apply_corrections(
    settings: Settings, path: Path, corrected_by: str, landing_dir: Path | None = None
) -> Path:
    """Validate the corrections, record the audit rows and write the correction file."""
    if not corrected_by.strip():
        raise ValueError("--by is required: who is making the correction")
    rows = read_corrections(path)
    if not rows:
        raise ValueError(f"{path.name} has no rows")

    with Warehouse(settings, role="transformer", component="quarantine") as wh:
        current = {q["transaction_id"]: q for q in quarantined(wh)}
        pending = pending_corrections(wh)
        products = {r[0] for r in wh.fetchall("SELECT product_id FROM staging.stg_products")}
        stores = {r[0] for r in wh.fetchall("SELECT store_id FROM staging.stg_stores")}

        problems, seen = [], set()
        for line, row in enumerate(rows, start=2):
            tx = row["transaction_id"].strip()
            errors = []
            if tx in seen:
                errors.append("transaction appears twice in this file")
            seen.add(tx)
            if tx not in current:
                errors.append("not in quarantine (only quarantined records can be corrected)")
            elif tx in pending:
                errors.append("a correction for it is already waiting to be loaded")
            errors += check_row(row, products, stores)
            if errors:
                problems.append(f"line {line} ({tx}): {'; '.join(errors)}")
        if problems:
            raise ValueError("no corrections applied:\n  " + "\n  ".join(problems))

        submitted_at = utcnow()
        landing = landing_dir or settings.landing_dir
        landing.mkdir(parents=True, exist_ok=True)
        target = landing / f"{CORRECTION_PREFIX}{submitted_at:%Y%m%dT%H%M%S%f}.csv"
        # Write under a name the pipeline ignores, record the audit trail, then rename: the
        # pipeline never sees a correction file without its audit rows.
        temp = target.with_suffix(".tmp")
        with temp.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(SALES_COLUMNS)
            for row in rows:
                writer.writerow([row[c].strip() for c in SALES_COLUMNS])
        wh.executemany(
            "INSERT INTO ops.quarantine_corrections (correction_id, transaction_id, "
            "original_issue, original_source_file, correction_file, reason, corrected_by, "
            "submitted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    str(uuid.uuid4()),
                    row["transaction_id"].strip(),
                    current[row["transaction_id"].strip()]["dq_issue"],
                    current[row["transaction_id"].strip()]["source_file"],
                    target.name,
                    row["correction_reason"].strip(),
                    corrected_by.strip(),
                    submitted_at,
                )
                for row in rows
            ],
        )
        temp.rename(target)
    return target


def export(rows: list[dict], out: Path) -> None:
    with out.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, EXPORT_COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {k: ("" if v is None else v) for k, v in row.items()} | {"correction_reason": ""}
            )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Inspect and correct quarantined sales")
    sub = parser.add_subparsers(dest="command", required=True)
    ls = sub.add_parser("list", help="show quarantined transactions")
    ls.add_argument("--issue", help="only this dq_issue, e.g. invalid_quantity")
    ls.add_argument("--limit", type=int, default=20)
    ex = sub.add_parser("export", help="write quarantined records to an editable CSV")
    ex.add_argument("--out", type=Path, required=True)
    ex.add_argument("--issue")
    ap = sub.add_parser("apply", help="submit corrected records for reprocessing")
    ap.add_argument("file", type=Path)
    ap.add_argument("--by", required=True, help="who is making the correction")
    args = parser.parse_args(argv)
    settings = load_settings()

    if args.command == "apply":
        try:
            target = apply_corrections(settings, args.file, args.by)
        except ValueError as exc:
            print(exc, file=sys.stderr)
            return 1
        print(f"Correction file written: {target}. Run `python -m retailflow.pipeline` to load it.")
        return 0

    with Warehouse(settings, role="transformer", component="quarantine") as wh:
        rows = quarantined(wh, args.issue)
    if args.command == "export":
        export(rows, args.out)
        print(f"{len(rows)} quarantined records written to {args.out}")
        return 0
    counts: dict[str, int] = {}
    for row in rows:
        counts[row["dq_issue"]] = counts.get(row["dq_issue"], 0) + 1
    print(f"{len(rows)} quarantined transactions: {counts}")
    for row in rows[: args.limit]:
        print(
            f"  {row['transaction_id']:<12} {row['dq_issue']:<22} qty={row['quantity']!s:<6} "
            f"price={row['unit_price']!s:<8} product={row['product_id']} ({row['source_file']})"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
