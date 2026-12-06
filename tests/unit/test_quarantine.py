"""Quarantine correction checks (no database)."""

import pytest

from retailflow.quarantine import check_row, read_corrections

PRODUCTS, STORES = {"P0001"}, {"S001"}
GOOD = {
    "transaction_id": "T1",
    "transaction_ts": "2025-03-04 10:22:11",
    "store_id": " s001",
    "customer_id": "C1",
    "product_id": "p0001",
    "quantity": "2",
    "unit_price": "9.99",
    "discount_pct": "0.1",
    "payment_method": "card",
    "correction_reason": "store confirmed the quantity",
}


def test_a_valid_correction_passes_the_same_rules_as_dbt():
    assert check_row(GOOD, PRODUCTS, STORES) == []
    assert check_row(GOOD | {"transaction_ts": "04/03/2025 10:22"}, PRODUCTS, STORES) == []


@pytest.mark.parametrize(
    "change,message",
    [
        ({"quantity": "0"}, "quantity must be > 0"),
        ({"quantity": "two"}, "quantity must be a whole number"),
        ({"unit_price": "-1"}, "unit_price must be > 0"),
        ({"discount_pct": "1.5"}, "discount_pct must be between 0 and 1"),
        ({"product_id": "P9999"}, "unknown product_id P9999"),
        ({"store_id": "S999"}, "unknown store_id S999"),
        ({"transaction_ts": "yesterday"}, "transaction_ts must be YYYY-MM-DD HH:MM:SS"),
        ({"correction_reason": " "}, "correction_reason is required"),
    ],
)
def test_invalid_corrections_are_refused_with_a_reason(change, message):
    assert message in check_row(GOOD | change, PRODUCTS, STORES)


def test_correction_file_must_have_the_sales_columns_and_a_reason(tmp_path):
    path = tmp_path / "fixes.csv"
    path.write_text("transaction_id,quantity\nT1,2\n")
    with pytest.raises(ValueError, match="missing columns"):
        read_corrections(path)
