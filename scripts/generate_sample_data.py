"""Generate synthetic landing datasets for local Lakehouse ingestion testing.

Creates realistic multi-entity landing files (orders JSON, customers CSV, products JSON)
including incremental batches and schema evolution samples so the framework runs 100% locally
without Azure or Databricks credentials.
"""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path


def generate_orders(landing_root: Path, include_evolved_batch: bool = False) -> None:
    """Write synthetic orders JSON-lines batches."""
    orders_dir = landing_root / "orders"
    orders_dir.mkdir(parents=True, exist_ok=True)

    batch_1 = [
        {
            "order_id": "ORD-1001",
            "customer_id": "CUST-01",
            "product_id": "PROD-01",
            "quantity": 2,
            "amount": 149.98,
            "currency": "USD",
            "order_date": "2026-12-01",
            "updated_at": "2026-12-01T08:15:00Z",
        },
        {
            "order_id": "ORD-1002",
            "customer_id": "CUST-02",
            "product_id": "PROD-02",
            "quantity": 1,
            "amount": 299.00,
            "currency": "USD",
            "order_date": "2026-12-01",
            "updated_at": "2026-12-01T10:30:00Z",
        },
        {
            "order_id": "ORD-1003",
            "customer_id": "CUST-03",
            "product_id": "PROD-01",
            "quantity": 3,
            "amount": 224.97,
            "currency": "USD",
            "order_date": "2026-12-02",
            "updated_at": "2026-12-02T14:45:00Z",
        },
    ]

    with (orders_dir / "orders_batch_001.json").open("w", encoding="utf-8") as fh:
        for row in batch_1:
            fh.write(json.dumps(row) + "\n")

    if include_evolved_batch:
        batch_2 = [
            {
                "order_id": "ORD-1004",
                "customer_id": "CUST-01",
                "product_id": "PROD-03",
                "quantity": 1,
                "amount": 89.50,
                "currency": "USD",
                "order_date": "2026-12-03",
                "updated_at": "2026-12-03T09:00:00Z",
                "promo_code": "WINTER15",
            },
            {
                "order_id": "ORD-1005",
                "customer_id": "CUST-04",
                "product_id": "PROD-02",
                "quantity": 2,
                "amount": 598.00,
                "currency": "USD",
                "order_date": "2026-12-03",
                "updated_at": "2026-12-03T11:20:00Z",
                "promo_code": None,
            },
        ]
        with (orders_dir / "orders_batch_002.json").open("w", encoding="utf-8") as fh:
            for row in batch_2:
                fh.write(json.dumps(row) + "\n")


def generate_customers(landing_root: Path) -> None:
    """Write synthetic customers CSV dataset."""
    customers_dir = landing_root / "customers"
    customers_dir.mkdir(parents=True, exist_ok=True)

    rows = [
        ["CUST-01", "Alice Chen", "Enterprise", "US-East", "2026-12-01T07:00:00Z"],
        ["CUST-02", "Marcus Vance", "Mid-Market", "US-West", "2026-12-01T09:30:00Z"],
        ["CUST-03", "Priya Nair", "Enterprise", "EU-Central", "2026-12-02T12:00:00Z"],
        ["CUST-04", "Diego Morales", "SMB", "US-East", "2026-12-03T08:10:00Z"],
    ]

    with (customers_dir / "customers_batch_001.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["customer_id", "full_name", "segment", "region", "modified_at"])
        writer.writerows(rows)


def generate_products(landing_root: Path) -> None:
    """Write synthetic products catalog JSON dataset."""
    products_dir = landing_root / "products"
    products_dir.mkdir(parents=True, exist_ok=True)

    products = [
        {"product_id": "PROD-01", "sku": "SKU-771", "category": "Compute", "unit_price": 74.99},
        {"product_id": "PROD-02", "sku": "SKU-882", "category": "Storage", "unit_price": 299.00},
        {"product_id": "PROD-03", "sku": "SKU-993", "category": "Networking", "unit_price": 89.50},
    ]

    with (products_dir / "products_full.json").open("w", encoding="utf-8") as fh:
        for row in products:
            fh.write(json.dumps(row) + "\n")


def generate_all(landing_root: Path, include_evolved_batch: bool = False) -> None:
    """Generate all landing zone datasets."""
    generate_orders(landing_root, include_evolved_batch=include_evolved_batch)
    generate_customers(landing_root)
    generate_products(landing_root)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate local Lakehouse sample landing data.")
    parser.add_argument("--landing-root", default="data/landing")
    parser.add_argument(
        "--include-evolved-batch",
        action="store_true",
        help="Also generate a second incremental batch with an evolved column.",
    )
    args = parser.parse_args()

    root = Path(args.landing_root)
    generate_all(root, include_evolved_batch=args.include_evolved_batch)
    print(f"Generated sample landing data under {root.resolve()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
