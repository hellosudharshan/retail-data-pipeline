"""Synthetic retail source system.

`generate(day)` returns what the source "exports" for one business day:

- stores, products: small reference tables (full copy every day)
- customers: full copy of all customers as of that day. Every day about 2% of
  customers move house, so their city/address changes (-> SCD Type 2 later).
- orders: one row per order line.

Realistic problems are added on purpose, so the pipeline has to deal with them:

- late-arriving records: ~5% of lines belong to orders placed 1-3 days earlier
- duplicate rows:        ~2% of lines appear twice
- nulls:                 some lines have no customer_id (guest checkout), no
                         quantity or no store_id; some customers have no email

Everything is seeded by the date, so the same day always gives the same data.
"""

import random
from datetime import date, datetime, time, timedelta

import pandas as pd

from pipeline.config import STORES

EPOCH = date(2025, 1, 1)  # customers exist from this date
N_CUSTOMERS = 300
MOVE_RATE = 0.02
LATE_RATE = 0.05
DUPLICATE_RATE = 0.02

CATEGORIES = {
    "Beverages": ["Filter Coffee 500g", "Masala Chai 250g", "Mango Juice 1L", "Lassi 200ml",
                  "Green Tea 100 bags"],
    "Snacks": ["Banana Chips 200g", "Murukku 250g", "Masala Peanuts 150g", "Bhujia 400g",
               "Digestive Biscuits"],
    "Dairy": ["Toned Milk 1L", "Paneer 200g", "Curd 500g", "Ghee 500ml", "Butter 100g"],
    "Personal Care": ["Neem Soap", "Coconut Hair Oil 300ml", "Herbal Toothpaste",
                      "Sunscreen SPF50", "Shampoo 340ml"],
    "Household": ["Dishwash Liquid 750ml", "Detergent 1kg", "Floor Cleaner 1L",
                  "Mosquito Repellent", "Garbage Bags 30pc"],
}
FIRST_NAMES = ["Arun", "Priya", "Karthik", "Divya", "Rahul", "Ananya", "Vikram", "Meera",
               "Suresh", "Lakshmi", "Arjun", "Kavya", "Rohit", "Sneha", "Ganesh", "Pooja"]
LAST_NAMES = ["Kumar", "Sharma", "Iyer", "Reddy", "Nair", "Patel", "Das", "Singh", "Menon",
              "Rao", "Gupta", "Pillai"]
STREETS = ["MG Road", "Anna Salai", "Link Road", "Park Street", "Residency Road", "Lake View",
           "Gandhi Nagar", "Station Road", "Temple Street", "Nehru Street"]


def products() -> pd.DataFrame:
    rows, rng, i = [], random.Random(7), 1
    for category, names in CATEGORIES.items():
        for name in names:
            rows.append({"product_id": f"P{i:03d}", "product_name": name, "category": category,
                         "unit_price": round(rng.uniform(30, 600), 2)})
            i += 1
    return pd.DataFrame(rows)


def stores() -> pd.DataFrame:
    return pd.DataFrame(STORES)


def _address(rng: random.Random) -> dict:
    city = rng.choice(STORES)["city"]
    return {"address": f"{rng.randint(1, 250)}, {rng.choice(STREETS)}", "city": city}


def customers(day: date) -> pd.DataFrame:
    """State of every customer on `day`, replaying the daily moves since EPOCH."""
    rng = random.Random(1)
    people = {}
    for n in range(1, N_CUSTOMERS + 1):
        first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
        email = None if rng.random() < 0.05 else f"{first}.{last}{n}@example.com".lower()
        people[f"C{n:04d}"] = {"customer_id": f"C{n:04d}", "first_name": first,
                               "last_name": last, "email": email, **_address(rng),
                               "updated_at": datetime.combine(EPOCH, time())}
    d = EPOCH + timedelta(days=1)
    while d <= day:
        move_rng = random.Random(d.toordinal())
        for customer in people.values():
            if move_rng.random() < MOVE_RATE:
                customer.update(_address(move_rng),
                                updated_at=datetime.combine(d, time(move_rng.randint(6, 22))))
        d += timedelta(days=1)
    return pd.DataFrame(list(people.values()))


def _order_lines(order_day: date, order_id: str, rng: random.Random, prices: dict) -> list[dict]:
    ts = datetime.combine(order_day, time(rng.randint(8, 21), rng.randint(0, 59)))
    customer_id = None if rng.random() < 0.03 else f"C{rng.randint(1, N_CUSTOMERS):04d}"
    store_id = rng.choice(STORES)["store_id"]
    lines = []
    for n, product_id in enumerate(rng.sample(sorted(prices), rng.randint(1, 4)), start=1):
        lines.append({
            "order_line_id": f"{order_id}-{n}",
            "order_id": order_id,
            "order_ts": ts,
            "customer_id": customer_id,
            "store_id": None if rng.random() < 0.005 else store_id,
            "product_id": product_id,
            "quantity": None if rng.random() < 0.005 else rng.randint(1, 5),
            "unit_price": prices[product_id],
        })
    return lines


def orders(day: date) -> pd.DataFrame:
    rng = random.Random(day.toordinal() * 31)
    prices = dict(zip(products().product_id, products().unit_price, strict=True))
    n_orders = rng.randint(120, 180) + (40 if day.weekday() >= 5 else 0)  # busier weekends
    lines = []
    for i in range(1, n_orders + 1):
        late = rng.random() < LATE_RATE
        order_day = day - timedelta(days=rng.randint(1, 3)) if late else day
        lines += _order_lines(order_day, f"O{day:%Y%m%d}-{i:04d}", rng, prices)
    lines += [dict(line) for line in lines if rng.random() < DUPLICATE_RATE]  # exact duplicates
    df = pd.DataFrame(lines)
    df["quantity"] = df["quantity"].astype("Int64")  # integer column that allows nulls
    return df


def generate(day: date) -> dict[str, pd.DataFrame]:
    return {"stores": stores(), "products": products(), "customers": customers(day),
            "orders": orders(day)}
