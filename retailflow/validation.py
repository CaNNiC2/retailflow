"""File-level validation before anything is loaded.

Only the *structure* of a file is checked here (name, header, column counts). Row-level
problems such as invalid quantities are deliberately loaded into RAW untouched and handled
by dbt, so the raw layer always keeps a faithful copy of what the source sent.
"""

from __future__ import annotations

import csv
import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path

from retailflow.schemas import SOURCE_COLUMNS, entity_for_file

SAFE_FILENAME = re.compile(r"^[A-Za-z0-9_.-]+$")
MAX_ERRORS_REPORTED = 5


@dataclass
class ValidationResult:
    path: Path
    entity: str | None
    row_count: int = 0
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors


def file_checksum(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def validate_file(path: Path) -> ValidationResult:
    entity = entity_for_file(path.name)
    result = ValidationResult(path=path, entity=entity)
    if not SAFE_FILENAME.match(path.name):
        result.errors.append("file name may only contain letters, digits, '_', '-' and '.'")
        return result
    if entity is None:
        result.errors.append("unknown file: name does not match any source entity")
        return result

    expected = SOURCE_COLUMNS[entity]
    try:
        with path.open(newline="", encoding="utf-8") as fh:
            reader = csv.reader(fh)
            header = next(reader, None)
            if header is None:
                result.errors.append("file is empty")
                return result
            header = [h.strip() for h in header]
            if header != expected:
                missing = [c for c in expected if c not in header]
                extra = [c for c in header if c not in expected]
                detail = f"missing={missing} unexpected={extra}" if missing or extra else "order"
                result.errors.append(f"header does not match expected columns ({detail})")
                return result
            bad_lines = []
            for line_no, row in enumerate(reader, start=2):
                if len(row) != len(expected):
                    bad_lines.append(line_no)
                else:
                    result.row_count += 1
            if bad_lines:
                shown = bad_lines[:MAX_ERRORS_REPORTED]
                result.errors.append(
                    f"{len(bad_lines)} row(s) with wrong column count, first at lines {shown}"
                )
    except UnicodeDecodeError:
        result.errors.append("file is not valid UTF-8")
        return result

    if result.ok and result.row_count == 0:
        result.errors.append("file has a header but no data rows")
    return result
