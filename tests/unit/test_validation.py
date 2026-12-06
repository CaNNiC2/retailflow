from retailflow.schemas import SOURCE_COLUMNS, entity_for_file
from retailflow.validation import file_checksum, validate_file

SALES_HEADER = ",".join(SOURCE_COLUMNS["sales"])
GOOD_ROW = "T1,2025-01-01 10:00:00,S001,C00001,P0001,1,9.99,0,card"


def _write(tmp_path, name, text):
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_entity_detection():
    assert entity_for_file("sales_2025_03.csv") == "sales"
    assert entity_for_file("sales_late_2025_12.csv") == "sales"
    assert entity_for_file("products.csv") == "products"
    assert entity_for_file("invoices.csv") is None
    assert entity_for_file("sales_2025_03.json") is None


def test_valid_file_passes_and_counts_rows(tmp_path):
    path = _write(tmp_path, "sales_2025_01.csv", f"{SALES_HEADER}\n{GOOD_ROW}\n{GOOD_ROW}\n")
    result = validate_file(path)
    assert result.ok, result.errors
    assert result.entity == "sales"
    assert result.row_count == 2


def test_row_level_bad_values_are_not_rejected(tmp_path):
    # Invalid quantities are a data quality issue for dbt, not a structural file error.
    row = GOOD_ROW.replace(",1,9.99", ",two,9.99")
    assert validate_file(_write(tmp_path, "sales_x.csv", f"{SALES_HEADER}\n{row}\n")).ok


def test_missing_column_is_rejected(tmp_path):
    header = SALES_HEADER.replace(",payment_method", "")
    result = validate_file(_write(tmp_path, "sales_x.csv", f"{header}\nT1,a,b,c,d,1,2,0\n"))
    assert not result.ok
    assert "missing=['payment_method']" in result.errors[0]


def test_wrong_column_count_is_rejected(tmp_path):
    result = validate_file(_write(tmp_path, "sales_x.csv", f"{SALES_HEADER}\n{GOOD_ROW},extra\n"))
    assert not result.ok
    assert "wrong column count" in result.errors[0]


def test_empty_and_header_only_files_are_rejected(tmp_path):
    assert not validate_file(_write(tmp_path, "sales_a.csv", "")).ok
    assert not validate_file(_write(tmp_path, "sales_b.csv", f"{SALES_HEADER}\n")).ok


def test_unknown_and_unsafe_names_are_rejected(tmp_path):
    assert "unknown file" in validate_file(_write(tmp_path, "orders.csv", "a\n1\n")).errors[0]
    assert not validate_file(_write(tmp_path, "sales 1'.csv", f"{SALES_HEADER}\n{GOOD_ROW}\n")).ok


def test_checksum_depends_on_content_not_name(tmp_path):
    a = _write(tmp_path, "sales_a.csv", f"{SALES_HEADER}\n{GOOD_ROW}\n")
    b = _write(tmp_path, "sales_b.csv", f"{SALES_HEADER}\n{GOOD_ROW}\n")
    c = _write(tmp_path, "sales_c.csv", f"{SALES_HEADER}\n{GOOD_ROW.replace('T1', 'T2')}\n")
    assert file_checksum(a) == file_checksum(b) != file_checksum(c)
