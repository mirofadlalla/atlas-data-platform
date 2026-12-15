'''
E-commerce DEMO / TEST FIXTURE. Not part of the production pipeline.

Generates deterministic synthetic data for three tenants (customers, products, orders, order
items, returns), including schema drift and injected data-quality issues, as CSV files laid out
as ``<output-dir>/<tenant_id>/<dataset>.csv``.

By default it writes to ``examples/ecommerce/landing/`` (git-ignored), never to the platform's
landing zone. To run the demo through the pipeline, point the pipeline at that folder:

    python examples/ecommerce/generate_data.py
    ATLAS_LANDING_DIR=examples/ecommerce/landing python scripts/ingest_bronze.py
'''
import argparse
import csv
import random
from pathlib import Path
from datetime import date, timedelta


BASE_DIR = Path(__file__).resolve().parent / "landing"
SEED = 42
REFERENCE_DATE = date(2026, 12, 1)

random.seed(SEED)

FIRST_NAMES = ["Omar", "Ahmed", "Mona", "Sara", "Youssef", "Ali", "Nour"]
LAST_NAMES = ["Hassan", "Mohamed", "Fadl", "Ibrahim", "Khaled", "Adel"]

PRODUCTS = [
    ("P001", "Laptop", "Electronics", 1200),
    ("P002", "Mouse", "Electronics", 25),
    ("P003", "Keyboard", "Electronics", 75),
    ("P004", "Monitor", "Electronics", 350),
    ("P005", "Desk", "Furniture", 220),
    ("P006", "Chair", "Furniture", 180),
    ("P007", "Notebook", "Stationery", 5),
    ("P008", "Pen", "Stationery", 2),
    ("P009", "Backpack", "Accessories", 45),
    ("P010", "Headphones", "Electronics", 90),
]

STATUSES = ["pending", "processing", "shipped", "delivered", "cancelled"]


def random_date(start_days_ago=365, reference_date=REFERENCE_DATE):
    start = reference_date - timedelta(days=start_days_ago)
    return start + timedelta(days=random.randint(0, start_days_ago))


def write_csv(path, rows):
    if not rows:
        return

    path.parent.mkdir(parents=True, exist_ok=True)

    fieldnames = list(dict.fromkeys(
        key for row in rows for key in row.keys()
    ))

    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_customers(count=50, reference_date=REFERENCE_DATE):
    customers = []

    for i in range(1, count + 1):
        first = random.choice(FIRST_NAMES)
        last = random.choice(LAST_NAMES)

        customers.append({
            "customer_id": f"C{i:04d}",
            "first_name": first,
            "last_name": last,
            "email": f"{first.lower()}.{last.lower()}{i}@example.com",
            "country": random.choice(["Egypt", "UAE", "Saudi Arabia"]),
            "created_at": random_date(reference_date=reference_date).isoformat(),
        })

    return customers


def generate_products():
    return [
        {
            "product_id": product[0],
            "product_name": product[1],
            "category": product[2],
            "unit_price": product[3],
        }
        for product in PRODUCTS
    ]


def generate_orders(customers, count=100, schema_evolution=False, reference_date=REFERENCE_DATE):
    orders = []

    for i in range(1, count + 1):
        order_date = random_date(reference_date=reference_date)
        order = {
            "order_id": f"O{i:05d}",
            "customer_id": random.choice(customers)["customer_id"],
            "order_date": order_date.isoformat(),
            "status": random.choice(STATUSES),
            "total_amount": 0,
        }

        # Tenant 003: additive schema evolution
        if schema_evolution:
            order.update({
                "currency": random.choice(["USD", "EGP", "SAR"]),
                "sales_channel": random.choice(["web", "mobile", "store"]),
                "source_updated_at": order_date.isoformat(),
            })

        orders.append(order)

    return orders


def generate_order_items(orders, products):
    items = []
    item_counter = 1

    for order in orders:
        number_of_items = random.randint(1, 4)
        order_total = 0

        for _ in range(number_of_items):
            product = random.choice(products)
            quantity = random.randint(1, 5)
            unit_price = product["unit_price"]
            subtotal = quantity * unit_price

            items.append({
                "order_item_id": f"OI{item_counter:06d}",
                "order_id": order["order_id"],
                "product_id": product["product_id"],
                "quantity": quantity,
                "unit_price": unit_price,
                "subtotal": subtotal,
            })

            order_total += subtotal
            item_counter += 1

        order["total_amount"] = order_total

    return items


def generate_returns(order_items, reference_date=REFERENCE_DATE):
    returns = []

    eligible_items = random.sample(
        order_items,
        k=max(1, int(len(order_items) * 0.08))
    )

    for i, item in enumerate(eligible_items, start=1):
        returns.append({
            "return_id": f"R{i:05d}",
            "order_item_id": item["order_item_id"],
            "return_date": random_date(90, reference_date=reference_date).isoformat(),
            "refund_amount": item["subtotal"],
            "reason": random.choice([
                "damaged",
                "wrong_item",
                "customer_request",
            ]),
        })

    return returns


def inject_quality_issues(customers, orders, items, returns):
    # Duplicate customer and order records
    customers.append(customers[0].copy())
    orders.append(orders[0].copy())

    # Null values
    customers[1]["email"] = ""
    orders[1]["customer_id"] = ""

    # Invalid values
    items[0]["quantity"] = -5
    items[1]["product_id"] = "INVALID_PRODUCT"
    returns[0]["refund_amount"] = -100


def generate_tenant(tenant_id, reference_date=REFERENCE_DATE):
    customers = generate_customers(reference_date=reference_date)
    products = generate_products()

    orders = generate_orders(
        customers,
        schema_evolution=(tenant_id == "tenant_003"),
        reference_date=reference_date,
    )

    items = generate_order_items(orders, products)
    returns = generate_returns(items, reference_date=reference_date)

    if tenant_id == "tenant_002":
        inject_quality_issues(customers, orders, items, returns)

    output_dir = BASE_DIR / tenant_id

    write_csv(output_dir / "customers.csv", customers)
    write_csv(output_dir / "products.csv", products)
    write_csv(output_dir / "orders.csv", orders)
    write_csv(output_dir / "order_items.csv", items)
    write_csv(output_dir / "returns.csv", returns)

    print(f"[OK] Generated {tenant_id}")
    print(f"     Customers: {len(customers)}")
    print(f"     Products: {len(products)}")
    print(f"     Orders: {len(orders)}")
    print(f"     Order Items: {len(items)}")
    print(f"     Returns: {len(returns)}")


def main(reference_date=REFERENCE_DATE):
    random.seed(SEED)

    for tenant_id in [
        "tenant_001",
        "tenant_002",
        "tenant_003",
    ]:
        generate_tenant(tenant_id, reference_date=reference_date)

    print("\nSynthetic data generation completed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate deterministic synthetic multi-tenant CSV datasets."
    )
    parser.add_argument(
        "--reference-date",
        type=date.fromisoformat,
        default=REFERENCE_DATE,
        help="Anchor date (YYYY-MM-DD) for deterministic date generation.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Where to write <tenant_id>/<dataset>.csv (default: examples/ecommerce/landing).",
    )
    args = parser.parse_args()
    if args.output_dir is not None:
        BASE_DIR = args.output_dir
    main(reference_date=args.reference_date)
