"""Create the raw input files for the example pipeline (fixed random seed, so every run is identical).

Writes to data/raw/:
    orders_2026_07.csv, orders_2026_08.csv, orders_2026_09.csv   monthly order extracts from the billing system
    customers.csv                                                customer master (made-up companies, example.com emails)
    products.csv                                                 product master with list prices in Rs
    sales_targets.csv                                            monthly sales target per region, in Rs

Problems planted on purpose, so the validate step has something to catch:
    - about 1% of orders appear twice (the same order re-sent in a later extract)
    - about 0.5% have a quantity of zero or below
    - about 0.4% use a product code that is not in the product master
    - about 0.3% use a customer id that is not in the customer master
    - a handful have an impossible date (for example 2026-09-31)

The example pipeline also has a deliberately flaky step (fetch_targets) whose failures are
seeded in pipeline.yaml, not here.

To rehearse a failure and a resume (see the README):
    python make_sample_data.py --late-file broken   # adds orders_2026_10.csv with a renamed column
    python make_sample_data.py --late-file good     # replaces it with a correct file
    python make_sample_data.py --late-file none     # removes it again

Author : Swaminathan Narayanan
Repo   : https://github.com/Swami529796/mini-pipeline-orchestrator
"""
from __future__ import annotations

import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
RAW = HERE / "data" / "raw"
SEED = 20260714
REGIONS = {"North": ["Delhi", "Jaipur", "Lucknow", "Chandigarh"], "South": ["Chennai", "Bengaluru", "Kochi", "Hyderabad"],
           "East": ["Kolkata", "Bhubaneswar", "Patna", "Guwahati"], "West": ["Mumbai", "Pune", "Ahmedabad", "Surat"]}
FIRST = ["Aarav", "Meera", "Kabir", "Ananya", "Rohan", "Isha", "Vikram", "Diya", "Arjun", "Nisha", "Karthik", "Pooja"]
COMPANY_A = ["Sundar", "Kaveri", "Himalaya", "Lotus", "Deccan", "Coromandel", "Saffron", "Ganga", "Nilgiri", "Konkan",
             "Vindhya", "Narmada", "Indus", "Malabar", "Aravalli"]
COMPANY_B = ["Traders", "Retail", "Distributors", "Enterprises", "Stores", "Mart", "Supplies", "Agencies"]
CATEGORIES = {"Stationery": (40, 600), "Electronics": (900, 25000), "Furniture": (2500, 30000),
              "Pantry": (60, 900), "Cleaning": (80, 1200)}
MONTHS = [(2026, 7), (2026, 8), (2026, 9)]
LATE_MONTH = (2026, 10)
ORDER_FIELDS = ["order_id", "order_date", "customer_id", "product_code", "qty", "unit_price_rs"]


def write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def make_masters(rng: random.Random):
    customers = []
    used = set()
    for i in range(1, 321):
        while True:
            name = f"{rng.choice(COMPANY_A)} {rng.choice(COMPANY_B)}"
            name = name if name not in used else f"{name} {rng.choice(['Pvt Ltd', 'LLP', '& Co'])}"
            if name not in used:
                used.add(name)
                break
        region = rng.choice(list(REGIONS))
        contact = rng.choice(FIRST).lower()
        handle = name.lower().replace(" & ", "-").replace(" ", "-")
        customers.append([f"C{i:04d}", name, rng.choice(REGIONS[region]), region, f"{contact}@{handle}.example.com"])
    products = []
    for i in range(1, 61):
        category = rng.choice(list(CATEGORIES))
        low, high = CATEGORIES[category]
        products.append([f"P{i:03d}", f"{category} item {i:03d}", category, round(rng.uniform(low, high), -1)])
    return customers, products


def make_orders(rng: random.Random, year: int, month: int, customers, products, start_id: int, n: int):
    first = date(year, month, 1)
    days = ((first.replace(month=month % 12 + 1, year=year + month // 12)) - first).days
    weights = [rng.paretovariate(1.6) for _ in customers]          # a few big customers, many small ones
    rows = []
    for k in range(n):
        customer = rng.choices(customers, weights=weights)[0]
        product = rng.choice(products)
        price = round(product[3] * rng.uniform(0.85, 1.0), 2)           # discounts off list price
        qty = max(1, int(rng.lognormvariate(1.3, 0.7)))
        order_date = (first + timedelta(days=rng.randrange(days))).isoformat()
        row = [f"SO-{start_id + k:06d}", order_date, customer[0], product[0], qty, price]
        roll = rng.random()
        if roll < 0.005:
            row[4] = rng.choice([0, -1, -3])                            # zero or negative quantity
        elif roll < 0.009:
            row[3] = f"P{rng.randint(900, 999)}"                       # product not in the master
        elif roll < 0.012:
            row[2] = f"C{rng.randint(9000, 9999)}"                     # customer not in the master
        elif roll < 0.0135:
            row[1] = f"{year}-{month:02d}-{days + 1}"                  # impossible date
        rows.append(row)
    repeats = rng.sample(rows, k=n // 100)                              # the same order sent again
    return rows + [list(r) for r in repeats]


def make_targets(rng: random.Random):
    rows = []
    for region in REGIONS:
        base = rng.uniform(0.9e7, 1.2e7)
        for year, month in MONTHS + [LATE_MONTH]:
            rows.append([region, f"{year}-{month:02d}", round(base * rng.uniform(0.95, 1.1), -4)])
    return rows


def write_late_file(kind: str) -> None:
    path = RAW / f"orders_{LATE_MONTH[0]}_{LATE_MONTH[1]:02d}.csv"
    if kind == "none":
        if path.exists():
            path.unlink()
            print(f"Removed {path.relative_to(HERE).as_posix()}")
        return
    rng = random.Random(SEED + 10)
    customers, products = make_masters(random.Random(SEED))
    rows = make_orders(rng, *LATE_MONTH, customers, products, start_id=900_001, n=2_300)
    header = list(ORDER_FIELDS)
    if kind == "broken":
        header[header.index("qty")] = "quantity"                        # the billing system renamed a column
    write_csv(path, header, rows)
    print(f"Wrote {path.relative_to(HERE).as_posix()} ({kind}): {len(rows):,} rows, columns: {', '.join(header)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Create the example pipeline's raw input files.")
    parser.add_argument("--late-file", choices=["good", "broken", "none"],
                        help="only add (or remove) a late October orders file, to rehearse a failure and a resume")
    args = parser.parse_args()
    RAW.mkdir(parents=True, exist_ok=True)
    if args.late_file:
        write_late_file(args.late_file)
        return

    rng = random.Random(SEED)
    customers, products = make_masters(rng)
    write_csv(RAW / "customers.csv", ["customer_id", "customer_name", "city", "region", "email"], customers)
    write_csv(RAW / "products.csv", ["product_code", "product_name", "category", "list_price_rs"], products)
    next_id = 100_001
    for year, month in MONTHS:
        rows = make_orders(rng, year, month, customers, products, next_id, n=rng.randint(2_300, 2_600))
        next_id += 100_000
        write_csv(RAW / f"orders_{year}_{month:02d}.csv", ORDER_FIELDS, rows)
        print(f"Wrote data/raw/orders_{year}_{month:02d}.csv: {len(rows):,} rows")
    write_csv(RAW / "sales_targets.csv", ["region", "month", "target_rs"], make_targets(rng))
    write_late_file("none")
    print(f"Wrote customers.csv ({len(customers)}), products.csv ({len(products)}), sales_targets.csv to data/raw/")


if __name__ == "__main__":
    main()
