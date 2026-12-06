"""Deterministic synthetic retail dataset with intentional data quality issues.

The same seed and settings always produce byte-identical files. A manifest records exactly
which issues were injected, so tests can check that the pipeline detects all of them.

Usage:
    python -m retailflow.generate --release initial
    python -m retailflow.generate --release incremental
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

from retailflow.config import load_settings
from retailflow.schemas import SOURCE_COLUMNS, entity_for_file

# Every product's first version is effective from this date (before any sale).
INITIAL_EFFECTIVE_FROM = "2024-01-01"

CATEGORIES = {
    # canonical name: (price range, inconsistent spellings seen in the source system)
    "Electronics": ((25, 900), ["electronics", "ELECTRONICS", " Electronics "]),
    "Grocery": ((1, 25), ["grocery", "Groceries"]),
    "Home & Kitchen": ((8, 250), ["Home and Kitchen", "home & kitchen"]),
    "Clothing": ((10, 150), ["clothing", "Apparel"]),
    "Beauty": ((5, 80), ["beauty ", "BEAUTY"]),
    "Sports": ((10, 300), ["sports", "Sport"]),
    "Toys": ((5, 120), ["toys", "TOYS"]),
    "Books": ((6, 45), ["books", "Book"]),
}
BRANDS = ["Northwind", "Acme", "Globex", "Initech", "Umbra", "Vertex", "Lumen", "Orbit"]
CITIES = [
    ("Pristina", "Central"),
    ("Mitrovica", "North"),
    ("Peja", "West"),
    ("Prizren", "South"),
    ("Gjilan", "East"),
    ("Ferizaj", "South"),
    ("Gjakova", "West"),
]
FIRST_NAMES = [
    "Arta",
    "Blerim",
    "Drita",
    "Ermal",
    "Fjolla",
    "Genc",
    "Hana",
    "Ilir",
    "Jeta",
    "Kushtrim",
    "Lira",
    "Mergim",
    "Nora",
    "Orges",
    "Rina",
    "Shpend",
    "Teuta",
    "Valon",
    "Vlora",
    "Zana",
]
LAST_NAMES = [
    "Krasniqi",
    "Gashi",
    "Berisha",
    "Hoxha",
    "Morina",
    "Shala",
    "Bytyqi",
    "Kastrati",
    "Rexhepi",
    "Hasani",
]
PAYMENT_METHODS = {"card": 0.55, "cash": 0.25, "mobile_wallet": 0.15, "gift_card": 0.05}
PAYMENT_VARIANTS = {
    "card": ["Card", "CARD ", "credit_card", "Debit Card"],
    "cash": ["Cash", " CASH"],
    "mobile_wallet": ["Mobile Wallet", "mobile-wallet"],
    "gift_card": ["Gift Card", "GIFT_CARD"],
}
LOYALTY_TIERS = ["bronze", "silver", "gold", "platinum"]


@dataclass
class GeneratorConfig:
    seed: int = 42
    transactions: int = 50_000
    stores: int = 25
    products: int = 500
    customers: int = 5_000
    start_date: date = date(2025, 1, 1)
    months: int = 12
    duplicate_rate: float = 0.015
    guest_checkout_rate: float = 0.02
    invalid_quantity_rate: float = 0.004
    invalid_product_rate: float = 0.003
    invalid_price_rate: float = 0.002
    late_arrival_rate: float = 0.02
    format_issue_rate: float = 0.05
    customer_missing_value_rate: float = 0.03

    def validate(self) -> None:
        if min(self.transactions, self.stores, self.products, self.customers, self.months) <= 0:
            raise ValueError("counts and months must be positive")
        if self.months < 2:
            raise ValueError("at least 2 months are needed to split initial/incremental releases")
        invalid = self.invalid_quantity_rate + self.invalid_product_rate + self.invalid_price_rate
        rates = [
            self.duplicate_rate,
            self.guest_checkout_rate,
            self.late_arrival_rate,
            self.format_issue_rate,
            self.customer_missing_value_rate,
            invalid,
        ]
        if any(r < 0 or r >= 1 for r in rates):
            raise ValueError("rates must be in [0, 1)")


@dataclass
class Manifest:
    seed: int
    unique_transactions: int = 0
    raw_sales_rows: int = 0
    duplicates_injected: int = 0
    guest_checkouts: int = 0
    invalid_quantity: int = 0
    invalid_product_reference: int = 0
    invalid_unit_price: int = 0
    late_arriving: int = 0
    format_issues: int = 0
    customers_with_missing_values: int = 0
    products_repriced: int = 0
    products_recategorised: int = 0
    files: dict[str, list[str]] = field(default_factory=dict)

    @property
    def expected_quarantined(self) -> int:
        return self.invalid_quantity + self.invalid_product_reference + self.invalid_unit_price


def _add_months(d: date, months: int) -> date:
    year = d.year + (d.month - 1 + months) // 12
    month = (d.month - 1 + months) % 12 + 1
    return date(year, month, 1)


def _format_ts(ts: datetime, style: int) -> str:
    if style == 1:
        return ts.strftime("%d/%m/%Y %H:%M")  # European style, no seconds
    if style == 2:
        return ts.strftime("%Y-%m-%dT%H:%M:%S")  # ISO 8601 with T
    return ts.strftime("%Y-%m-%d %H:%M:%S")  # canonical


class DatasetGenerator:
    def __init__(self, config: GeneratorConfig):
        config.validate()
        self.cfg = config
        self.rng = random.Random(config.seed)
        self.manifest = Manifest(seed=config.seed)

    # ---- reference data -------------------------------------------------
    def stores(self) -> list[dict]:
        rows = []
        for i in range(1, self.cfg.stores + 1):
            city, region = CITIES[(i - 1) % len(CITIES)]
            rows.append(
                {
                    "store_id": f"S{i:03d}",
                    "store_name": f"RetailFlow {city} #{(i - 1) // len(CITIES) + 1}",
                    "city": city,
                    "region": region,
                    "opened_date": (
                        date(2015, 1, 1) + timedelta(days=self.rng.randint(0, 3000))
                    ).isoformat(),
                    "store_size_sqm": str(self.rng.choice([350, 500, 800, 1200, 2000])),
                }
            )
        return rows

    def products(self) -> list[dict]:
        rows = []
        names = list(CATEGORIES)
        for i in range(1, self.cfg.products + 1):
            canonical = names[(i - 1) % len(names)]
            (low, high), variants = CATEGORIES[canonical]
            price = round(self.rng.uniform(low, high), 2)
            cost = round(price * self.rng.uniform(0.45, 0.8), 2)
            # About 1 in 4 products carries an inconsistent category spelling.
            category = self.rng.choice(variants) if self.rng.random() < 0.25 else canonical
            rows.append(
                {
                    "product_id": f"P{i:04d}",
                    "product_name": f"{self.rng.choice(BRANDS)} {canonical.split()[0]} Item {i}",
                    "category": category,
                    "brand": self.rng.choice(BRANDS),
                    "unit_price": f"{price:.2f}",
                    "unit_cost": f"{cost:.2f}",
                    "effective_from": INITIAL_EFFECTIVE_FROM,
                }
            )
        return rows

    def product_changes(self, products: list[dict]) -> list[dict]:
        """New versions of ~10% of products, effective the first day of the last month.

        Price and cost go up and about a quarter of them move to another category. This is
        what the SCD2 product history is for: December sales use the new price and cost, while
        earlier months keep the old ones. A separate random stream is used so the rest of the
        dataset is unchanged by this feature.
        """
        rng = random.Random(self.cfg.seed * 7919 + 1)
        effective = _add_months(self.cfg.start_date, self.cfg.months - 1).isoformat()
        names = list(CATEGORIES)
        changed = rng.sample(products, max(1, len(products) // 10))
        rows = []
        for p in sorted(changed, key=lambda r: r["product_id"]):
            price = round(float(p["unit_price"]) * rng.uniform(1.03, 1.12), 2)
            cost = round(min(float(p["unit_cost"]) * rng.uniform(1.0, 1.1), price * 0.9), 2)
            category = p["category"]
            if rng.random() < 0.25:
                category = rng.choice([c for c in names if c.lower() != category.lower()])
                self.manifest.products_recategorised += 1
            rows.append(
                p
                | {
                    "category": category,
                    "unit_price": f"{price:.2f}",
                    "unit_cost": f"{cost:.2f}",
                    "effective_from": effective,
                }
            )
        self.manifest.products_repriced = len(rows)
        return rows

    def customers(self) -> list[dict]:
        rows = []
        for i in range(1, self.cfg.customers + 1):
            first, last = self.rng.choice(FIRST_NAMES), self.rng.choice(LAST_NAMES)
            row = {
                "customer_id": f"C{i:05d}",
                "first_name": first,
                "last_name": last,
                "email": f"{first.lower()}.{last.lower()}{i}@example.com",
                "city": self.rng.choice(CITIES)[0],
                "signup_date": (
                    date(2020, 1, 1) + timedelta(days=self.rng.randint(0, 1800))
                ).isoformat(),
                "loyalty_tier": self.rng.choices(LOYALTY_TIERS, weights=[50, 30, 15, 5])[0],
            }
            if self.rng.random() < self.cfg.customer_missing_value_rate:
                row[self.rng.choice(["email", "city", "loyalty_tier"])] = ""
                self.manifest.customers_with_missing_values += 1
            if self.rng.random() < self.cfg.format_issue_rate:
                row["first_name"] = row["first_name"].upper()  # inconsistent casing
            rows.append(row)
        return rows

    # ---- sales -----------------------------------------------------------
    def sales(
        self, products: list[dict], changes: list[dict] | None = None
    ) -> dict[str, list[dict]]:
        """Return sales rows grouped by output file name.

        A sale is priced with the product version in effect on its date (see product_changes).
        """
        cfg, rng, m = self.cfg, self.rng, self.manifest
        end_date = _add_months(cfg.start_date, cfg.months)
        span_seconds = int(
            (
                datetime.combine(end_date, datetime.min.time())
                - datetime.combine(cfg.start_date, datetime.min.time())
            ).total_seconds()
        )
        price_by_product = {p["product_id"]: float(p["unit_price"]) for p in products}
        new_price = {c["product_id"]: float(c["unit_price"]) for c in changes or []}
        change_date = date.fromisoformat(changes[0]["effective_from"]) if changes else date.max
        product_ids = list(price_by_product)
        product_weights = [1 / (rank + 10) for rank in range(len(product_ids))]  # long tail
        store_weights = [rng.uniform(0.5, 1.5) for _ in range(cfg.stores)]

        timestamps = sorted(
            datetime.combine(cfg.start_date, datetime.min.time())
            + timedelta(seconds=rng.randint(8 * 3600, span_seconds - 1))
            for _ in range(cfg.transactions)
        )
        last_month_start = _add_months(cfg.start_date, cfg.months - 1)
        files: dict[str, list[dict]] = {}

        for n, ts in enumerate(timestamps, start=1):
            ts = ts.replace(hour=rng.randint(8, 21))  # store opening hours
            product_id = rng.choices(product_ids, weights=product_weights)[0]
            price = price_by_product[product_id]
            if ts.date() >= change_date:
                price = new_price.get(product_id, price)
            store_idx = rng.choices(range(cfg.stores), weights=store_weights)[0]
            row = {
                "transaction_id": f"T{n:07d}",
                "transaction_ts": _format_ts(ts, 0),
                "store_id": f"S{store_idx + 1:03d}",
                "customer_id": f"C{rng.randint(1, cfg.customers):05d}",
                "product_id": product_id,
                "quantity": str(rng.choices([1, 2, 3, 4, 5], weights=[60, 22, 10, 5, 3])[0]),
                "unit_price": f"{price:.2f}",
                "discount_pct": rng.choices(["0", "0.05", "0.10", "0.20"], weights=[70, 15, 10, 5])[
                    0
                ],
                "payment_method": rng.choices(
                    list(PAYMENT_METHODS), weights=list(PAYMENT_METHODS.values())
                )[0],
            }

            # Guest checkout: customer is unknown (missing value, but a valid sale).
            if rng.random() < cfg.guest_checkout_rate:
                row["customer_id"] = ""
                m.guest_checkouts += 1

            # Inconsistent formatting (still valid after cleaning).
            if rng.random() < cfg.format_issue_rate:
                m.format_issues += 1
                issue = rng.randint(0, 3)
                if issue == 0:
                    row["transaction_ts"] = _format_ts(ts, rng.choice([1, 2]))
                elif issue == 1:
                    row["payment_method"] = rng.choice(PAYMENT_VARIANTS[row["payment_method"]])
                elif issue == 2:
                    row["store_id"] = f" {row['store_id'].lower()}"
                else:
                    row["unit_price"] = f"${row['unit_price']}"

            # At most one invalid-record issue per transaction so expected counts are exact.
            roll = rng.random()
            q_cut = cfg.invalid_quantity_rate
            p_cut = q_cut + cfg.invalid_product_rate
            if roll < q_cut:
                row["quantity"] = rng.choice(["0", "-1", "-3", "two"])
                m.invalid_quantity += 1
            elif roll < p_cut:
                row["product_id"] = f"P{rng.randint(9000, 9999)}"  # not in the product master
                m.invalid_product_reference += 1
            elif roll < p_cut + cfg.invalid_price_rate:
                row["unit_price"] = rng.choice(["-15.00", "", "N/A"])
                m.invalid_unit_price += 1

            # Late arrivals: an older transaction that only shows up in the final delivery.
            if ts.date() < last_month_start and rng.random() < cfg.late_arrival_rate:
                fname = f"sales_late_{last_month_start:%Y_%m}.csv"
                m.late_arriving += 1
            else:
                fname = f"sales_{ts:%Y_%m}.csv"
            files.setdefault(fname, []).append(row)

            # Duplicates: the source system re-sends the same transaction in the same file.
            if rng.random() < cfg.duplicate_rate:
                files[fname].append(dict(row))
                m.duplicates_injected += 1

        m.unique_transactions = cfg.transactions
        m.raw_sales_rows = cfg.transactions + m.duplicates_injected
        return files

    def build(self) -> dict[str, list[dict]]:
        """All files as {filename: rows}."""
        products = self.products()
        files = {
            "stores.csv": self.stores(),
            "products.csv": products,
            "customers.csv": self.customers(),
        }
        changes = self.product_changes(products)
        files.update(self.sales(products, changes))
        last_month = _add_months(self.cfg.start_date, self.cfg.months - 1)
        files[f"products_{last_month:%Y_%m}.csv"] = changes
        return files

    def releases(self, files: dict[str, list[dict]]) -> dict[str, list[str]]:
        """Split files into an initial delivery and a later incremental delivery."""
        last_month = _add_months(self.cfg.start_date, self.cfg.months - 1)
        incremental = {
            f"products_{last_month:%Y_%m}.csv",
            f"sales_{last_month:%Y_%m}.csv",
            f"sales_late_{last_month:%Y_%m}.csv",
        }
        initial = sorted(f for f in files if f not in incremental)
        return {"initial": initial, "incremental": sorted(f for f in files if f in incremental)}


def write_files(files: dict[str, list[dict]], names: list[str], output_dir: Path) -> list[Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for name in names:
        entity = entity_for_file(name)
        path = output_dir / name
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=SOURCE_COLUMNS[entity], lineterminator="\n")
            writer.writeheader()
            writer.writerows(files[name])
        written.append(path)
    return written


def generate(
    config: GeneratorConfig, release: str, output_dir: Path, manifest_path: Path | None = None
) -> tuple[list[Path], Manifest]:
    gen = DatasetGenerator(config)
    files = gen.build()
    releases = gen.releases(files)
    gen.manifest.files = releases
    names = releases["initial"] + releases["incremental"] if release == "all" else releases[release]
    written = write_files(files, names, output_dir)
    if manifest_path:
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        data = asdict(gen.manifest) | {
            "expected_quarantined": gen.manifest.expected_quarantined,
            "config": {k: str(v) for k, v in asdict(config).items()},
        }
        manifest_path.write_text(json.dumps(data, indent=2))
    return written, gen.manifest


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Generate the RetailFlow synthetic dataset")
    parser.add_argument("--release", choices=["initial", "incremental", "all"], default="all")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--transactions", type=int, default=50_000)
    parser.add_argument("--customers", type=int, default=5_000)
    parser.add_argument("--products", type=int, default=500)
    parser.add_argument("--stores", type=int, default=25)
    parser.add_argument(
        "--output", type=Path, default=None, help="defaults to RETAILFLOW_LANDING_DIR"
    )
    parser.add_argument("--manifest", type=Path, default=Path("data/manifest.json"))
    args = parser.parse_args(argv)

    output = args.output or load_settings().landing_dir
    config = GeneratorConfig(
        seed=args.seed,
        transactions=args.transactions,
        customers=args.customers,
        products=args.products,
        stores=args.stores,
    )
    written, manifest = generate(config, args.release, output, args.manifest)
    print(f"Wrote {len(written)} files to {output} (release={args.release}, seed={args.seed})")
    print(
        f"Injected: {manifest.duplicates_injected} duplicates, "
        f"{manifest.expected_quarantined} invalid rows, {manifest.late_arriving} late arrivals"
    )


if __name__ == "__main__":
    main()
