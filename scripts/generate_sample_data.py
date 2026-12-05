#!/usr/bin/env python3
"""Generate reproducible sample eCommerce clickstream CSV with controlled Veracity anomalies."""

import argparse
import csv
import os
import random
from datetime import datetime, timedelta


CATEGORIES = [
    "electronics.smartphone",
    "electronics.audio.headphone",
    "appliances.kitchen.refrigerators",
    "computers.notebook",
    "apparel.shoes",
    "",
]

BRANDS = ["apple", "samsung", "xiaomi", "sony", "lg", "nike", ""]
EVENT_TYPES = ["view", "view", "view", "view", "cart", "purchase"]


def generate_sample_csv(output_path: str, num_rows: int = 5000, seed: int = 42) -> dict:
    rng = random.Random(seed)
    parent = os.path.dirname(output_path)
    if parent:
        os.makedirs(parent, exist_ok=True)

    base_time = datetime(2019, 10, 1, 0, 0, 0)
    header = [
        "event_time",
        "event_type",
        "product_id",
        "category_id",
        "category_code",
        "brand",
        "price",
        "user_id",
        "user_session",
    ]

    stats = {
        "total_rows": num_rows,
        "invalid_price_rows": 0,
        "missing_key_rows": 0,
        "invalid_date_rows": 0,
        "duplicate_rows": 0,
    }

    rows = []
    unique_target = int(num_rows * 0.97)

    for idx in range(unique_target):
        ts = (base_time + timedelta(seconds=rng.randint(0, 30 * 86400 - 1))).strftime("%Y-%m-%d %H:%M:%S UTC")
        event_type = rng.choice(EVENT_TYPES)
        product_id = str(1000000 + rng.randint(1, 5000))
        category_id = str(2053013555000000000 + rng.randint(1, 999))
        category_code = rng.choice(CATEGORIES)
        brand = rng.choice(BRANDS)
        price = round(rng.uniform(10.0, 1200.0), 2)
        user_id = str(500000000 + rng.randint(1, 100000))
        user_session = f"sess-{idx:06d}-{rng.randint(1000, 9999)}"

        roll = rng.random()
        if roll < 0.02:
            price = round(-rng.uniform(1.0, 100.0), 2)
            stats["invalid_price_rows"] += 1
        elif roll < 0.03:
            user_id = ""
            stats["missing_key_rows"] += 1
        elif roll < 0.05:
            ts = "INVALID_DATE"
            stats["invalid_date_rows"] += 1

        rows.append([
            ts, event_type, product_id, category_id,
            category_code, brand, price, user_id, user_session
        ])

    # Inject exact duplicates from valid-looking rows
    while len(rows) < num_rows:
        dup = list(rng.choice(rows[:unique_target]))
        rows.append(dup)
        stats["duplicate_rows"] += 1

    rng.shuffle(rows)

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        writer.writerows(rows)

    return stats


def main():
    parser = argparse.ArgumentParser(description="Generate sample eCommerce CSV for local ETL testing")
    parser.add_argument("--output", default="sample_data/events_sample.csv")
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    stats = generate_sample_csv(args.output, args.rows, args.seed)
    print(f"Generated {args.output}: {stats}")


if __name__ == "__main__":
    main()
