"""Generate the synthetic seed data for the hybrid demo: customers and products
(CSV) and a few order events (JSON lines).

Deterministic (fixed seed) so the dimension IDs the Kafka event generator
targets (see ../config.yml, customer_id 1-300 / product_id 1-150) always
have a matching row here — the stream-static join in
src/streaming_orders.py only demonstrates anything if the keys line up.

The order events are what `orders.hybrid_enrichment` streams from files instead
of Kafka (seed_data/orders_events/*.json), so that pipeline runs with no broker.

Run once: `python scripts/generate_seed_data.py`
"""

import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

random.seed(42)

ROOT = Path(__file__).resolve().parent.parent
SEED_DIR = ROOT / "seed_data"

N_CUSTOMERS = 300
N_PRODUCTS = 150

FIRST_NAMES = [
    "Ana", "Luis", "Maria", "Carlos", "Sofia", "Diego", "Valentina", "Andres",
    "Camila", "Javier", "Isabella", "Miguel", "Lucia", "Sergio", "Paula",
    "Fernando", "Daniela", "Ricardo", "Gabriela", "Alejandro",
]
LAST_NAMES = [
    "Garcia", "Rodriguez", "Martinez", "Lopez", "Hernandez", "Gonzalez",
    "Perez", "Sanchez", "Ramirez", "Torres", "Flores", "Rivera", "Diaz",
    "Cruz", "Morales",
]
COUNTRIES = ["MX", "US", "CO", "AR", "CL", "ES", "BR", "PE"]
SEGMENTS = ["VIP", "regular", "nuevo"]
# Weighted so "regular" dominates like a real customer base would.
SEGMENT_WEIGHTS = [0.15, 0.65, 0.20]

CATEGORIES = [
    "electronics", "home", "fashion", "sports", "beauty", "toys",
    "groceries", "books", "garden", "automotive",
]
PRODUCT_ADJECTIVES = ["Pro", "Max", "Lite", "Plus", "Classic", "Eco", "Ultra", "Mini"]
PRODUCT_NOUNS = {
    "electronics": ["Headphones", "Speaker", "Charger", "Tablet", "Monitor"],
    "home": ["Blender", "Lamp", "Pillow", "Rug", "Cookware Set"],
    "fashion": ["Jacket", "Sneakers", "Backpack", "Watch", "Sunglasses"],
    "sports": ["Yoga Mat", "Dumbbell Set", "Bicycle Helmet", "Running Shoes", "Tent"],
    "beauty": ["Moisturizer", "Shampoo", "Perfume", "Lipstick", "Sunscreen"],
    "toys": ["Building Blocks", "Board Game", "Puzzle", "RC Car", "Plush Toy"],
    "groceries": ["Coffee Beans", "Olive Oil", "Pasta Pack", "Cereal Box", "Tea Set"],
    "books": ["Novel", "Cookbook", "Notebook Set", "Comic Bundle", "Atlas"],
    "garden": ["Plant Pot", "Hose", "Shovel", "Patio Chair", "Grill"],
    "automotive": ["Dash Cam", "Car Vacuum", "Seat Cover", "Tire Gauge", "Floor Mat"],
}
PRICE_RANGE_BY_CATEGORY = {
    "electronics": (25.0, 900.0),
    "home": (10.0, 300.0),
    "fashion": (15.0, 250.0),
    "sports": (10.0, 400.0),
    "beauty": (5.0, 120.0),
    "toys": (5.0, 150.0),
    "groceries": (2.0, 60.0),
    "books": (5.0, 45.0),
    "garden": (10.0, 350.0),
    "automotive": (8.0, 220.0),
}


def gen_customers() -> None:
    start = date(2019, 1, 1)
    end = date(2026, 8, 1)
    span_days = (end - start).days

    rows = []
    for customer_id in range(1, N_CUSTOMERS + 1):
        name = f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"
        segment = random.choices(SEGMENTS, weights=SEGMENT_WEIGHTS, k=1)[0]
        country = random.choice(COUNTRIES)
        signup_date = start + timedelta(days=random.randint(0, span_days))
        rows.append(
            {
                "customer_id": customer_id,
                "customer_name": name,
                "segment": segment,
                "country": country,
                "signup_date": signup_date.isoformat(),
            }
        )

    # A handful of intentional near-duplicates (same customer_id re-sent with a
    # later signup_date correction) so silver.clean_customers' dedup-by-latest
    # has something real to do, mirroring the batch demo's data-quality spirit.
    for customer_id in (3, 57, 210):
        original = next(r for r in rows if r["customer_id"] == customer_id)
        corrected = dict(original)
        corrected["signup_date"] = end.isoformat()
        rows.append(corrected)

    _write_csv(
        SEED_DIR / "customers.csv",
        ["customer_id", "customer_name", "segment", "country", "signup_date"],
        rows,
    )


def gen_products() -> None:
    rows = []
    for product_id in range(1, N_PRODUCTS + 1):
        category = CATEGORIES[(product_id - 1) % len(CATEGORIES)]
        noun = random.choice(PRODUCT_NOUNS[category])
        adjective = random.choice(PRODUCT_ADJECTIVES)
        name = f"{adjective} {noun}"
        lo, hi = PRICE_RANGE_BY_CATEGORY[category]
        base_price = round(random.uniform(lo, hi), 2)
        rows.append(
            {
                "product_id": product_id,
                "product_name": name,
                "category": category,
                "base_price": base_price,
            }
        )

    _write_csv(
        SEED_DIR / "products.csv",
        ["product_id", "product_name", "category", "base_price"],
        rows,
    )


#: 12 orders in 4 files: the pipeline reads one file per micro-batch.
N_ORDER_FILES = 4
ORDERS_PER_FILE = 3
CHANNELS = ["web", "app", "store"]
PAYMENT_METHODS = ["card", "paypal", "cash", "wallet"]


def gen_orders_events() -> None:
    # Its own generator: the customers and products above must come out the same
    # whatever is added here.
    rng = random.Random(42)
    first_order = datetime(2026, 8, 1, 9, 0, 0)
    out_dir = SEED_DIR / "orders_events"
    out_dir.mkdir(parents=True, exist_ok=True)

    n = 0
    for file_no in range(1, N_ORDER_FILES + 1):
        lines = []
        for _ in range(ORDERS_PER_FILE):
            n += 1
            lines.append(
                json.dumps(
                    {
                        "order_id": f"ord-{n:04d}",
                        "customer_id": rng.randint(1, N_CUSTOMERS),
                        "product_id": rng.randint(1, N_PRODUCTS),
                        "quantity": rng.randint(1, 5),
                        "unit_price": rng.randint(500, 50000) / 100,
                        "order_time": (first_order + timedelta(minutes=7 * n)).isoformat(),
                        "channel": rng.choice(CHANNELS),
                        "payment_method": rng.choice(PAYMENT_METHODS),
                    }
                )
            )
        path = out_dir / f"orders_{file_no:02d}.json"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"wrote {len(lines)} orders -> {path}")


def _write_csv(path: Path, fieldnames: list, rows: list) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows -> {path}")


if __name__ == "__main__":
    gen_customers()
    gen_products()
    gen_orders_events()
