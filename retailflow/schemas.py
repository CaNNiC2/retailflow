"""Expected structure of each source file. Shared by the generator, validator and loaders."""

SOURCE_COLUMNS: dict[str, list[str]] = {
    "stores": ["store_id", "store_name", "city", "region", "opened_date", "store_size_sqm"],
    # effective_from: the date a product version (price, cost, category) takes effect.
    "products": [
        "product_id",
        "product_name",
        "category",
        "brand",
        "unit_price",
        "unit_cost",
        "effective_from",
    ],
    "customers": [
        "customer_id",
        "first_name",
        "last_name",
        "email",
        "city",
        "signup_date",
        "loyalty_tier",
    ],
    "sales": [
        "transaction_id",
        "transaction_ts",
        "store_id",
        "customer_id",
        "product_id",
        "quantity",
        "unit_price",
        "discount_pct",
        "payment_method",
    ],
}

# Metadata columns added to every raw table at load time (lineage back to the source file).
METADATA_COLUMNS = ["_batch_id", "_source_file", "_source_row", "_loaded_at"]


def entity_for_file(filename: str) -> str | None:
    """Map a landing file name to its entity, e.g. 'sales_2025_03.csv' -> 'sales'."""
    name = filename.lower()
    if not name.endswith(".csv"):
        return None
    for entity in SOURCE_COLUMNS:
        if name == f"{entity}.csv" or name.startswith(f"{entity}_"):
            return entity
    return None
