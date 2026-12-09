"""Synthetic e-commerce data generator.

Produces daily CSV drops that behave like a real source system:

* new customers arrive every day, some existing customers change city (updates)
* some product prices change
* new orders arrive daily; open orders move through
  processing -> invoiced -> shipped -> delivered (or get canceled) on later days,
  so the *same order_id* shows up again with a newer ``updated_at``
* a small share of rows is deliberately dirty (duplicates, bad casing, stray
  whitespace) so the silver layer has real cleaning work to do

Output layout (Hive-style partitions, one folder per ingest day)::

    data/raw/<table>/ingest_date=YYYY-MM-DD/<table>.csv
"""
from __future__ import annotations

import argparse
import csv
import random
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

from faker import Faker

TS_FMT = "%Y-%m-%d %H:%M:%S"

CATEGORIES = {
    "electronics": (1500, 60000),
    "home_kitchen": (200, 8000),
    "fashion": (300, 5000),
    "books": (100, 1200),
    "beauty": (150, 3000),
    "sports": (400, 9000),
    "toys": (200, 3500),
    "grocery": (50, 1500),
}
NEXT_STATUS = {"processing": "invoiced", "invoiced": "shipped", "shipped": "delivered"}
PAYMENT_TYPES = ["credit_card", "upi", "debit_card", "net_banking", "cash_on_delivery"]
PAYMENT_WEIGHTS = [35, 40, 10, 8, 7]

COLUMNS = {
    "customers": ["customer_id", "name", "email", "city", "state", "signup_date", "updated_at"],
    "products": ["product_id", "product_name", "category", "price", "updated_at"],
    "orders": [
        "order_id", "customer_id", "order_status", "order_purchase_ts",
        "order_delivered_ts", "order_estimated_delivery_ts", "updated_at",
    ],
    "order_items": ["order_id", "order_item_id", "product_id", "quantity", "unit_price"],
    "payments": ["order_id", "payment_type", "installments", "payment_value"],
}


def _ts(dt: datetime) -> str:
    return dt.strftime(TS_FMT)


class EcommerceGenerator:
    def __init__(self, seed: int = 42, dirty_rate: float = 0.01,
                 initial_customers: int = 2000, initial_products: int = 300):
        self.rng = random.Random(seed)
        Faker.seed(seed)
        self.fake = Faker("en_IN")
        self.dirty_rate = dirty_rate
        self.customers: dict[str, dict] = {}
        self.products: dict[str, dict] = {}
        self.open_orders: dict[str, dict] = {}
        self._cust_seq = 0
        self._prod_seq = 0
        self._order_seq = 0
        self._initial_customers = initial_customers
        self._initial_products = initial_products

    # ---------- entity factories ----------
    def _new_customer(self, day: date) -> dict:
        self._cust_seq += 1
        cid = f"C{self._cust_seq:07d}"
        row = {
            "customer_id": cid,
            "name": self.fake.name(),
            "email": f"user{self._cust_seq}@example.com",
            "city": self.fake.city(),
            "state": self.fake.state(),
            "signup_date": day.isoformat(),
            "updated_at": _ts(datetime.combine(day, datetime.min.time())),
        }
        self.customers[cid] = row
        return row

    def _new_product(self, day: date) -> dict:
        self._prod_seq += 1
        pid = f"P{self._prod_seq:05d}"
        category = self.rng.choice(list(CATEGORIES))
        lo, hi = CATEGORIES[category]
        row = {
            "product_id": pid,
            "product_name": f"{category.replace('_', ' ').title()} Item {self._prod_seq}",
            "category": category,
            "price": round(self.rng.uniform(lo, hi), 2),
            "updated_at": _ts(datetime.combine(day, datetime.min.time())),
        }
        self.products[pid] = row
        return row

    # ---------- one day of data ----------
    def generate_day(self, day: date, orders_per_day: int, first_day: bool) -> dict[str, list[dict]]:
        midnight = datetime.combine(day, datetime.min.time())
        out: dict[str, list[dict]] = {t: [] for t in COLUMNS}

        # customers: initial load, then new signups + a few updates
        if first_day:
            for _ in range(self._initial_customers):
                out["customers"].append(dict(self._new_customer(day)))
            for _ in range(self._initial_products):
                out["products"].append(dict(self._new_product(day)))
        else:
            for _ in range(max(1, orders_per_day // 10)):
                out["customers"].append(dict(self._new_customer(day)))
            for cid in self.rng.sample(list(self.customers), k=max(1, len(self.customers) // 100)):
                row = self.customers[cid]
                row["city"], row["state"] = self.fake.city(), self.fake.state()
                row["updated_at"] = _ts(midnight + timedelta(hours=self.rng.randint(1, 23)))
                out["customers"].append(dict(row))
            for pid in self.rng.sample(list(self.products), k=max(1, len(self.products) // 50)):
                row = self.products[pid]
                row["price"] = round(row["price"] * self.rng.uniform(0.9, 1.15), 2)
                row["updated_at"] = _ts(midnight + timedelta(hours=self.rng.randint(1, 23)))
                out["products"].append(dict(row))

        # advance orders that are still open from earlier days
        for oid in list(self.open_orders):
            if self.rng.random() < 0.5:
                order = self.open_orders[oid]
                now = midnight + timedelta(seconds=self.rng.randint(0, 86399))
                if self.rng.random() < 0.03:
                    order["order_status"] = "canceled"
                else:
                    order["order_status"] = NEXT_STATUS[order["order_status"]]
                    if order["order_status"] == "delivered":
                        order["order_delivered_ts"] = _ts(now)
                order["updated_at"] = _ts(now)
                out["orders"].append(dict(order))
                if order["order_status"] in ("delivered", "canceled"):
                    del self.open_orders[oid]

        # brand-new orders
        customer_ids = list(self.customers)
        product_ids = list(self.products)
        n_orders = int(orders_per_day * self.rng.uniform(0.8, 1.2))
        for _ in range(n_orders):
            self._order_seq += 1
            oid = f"O{self._order_seq:09d}"
            purchase = midnight + timedelta(seconds=self.rng.randint(0, 86399))
            status = self.rng.choices(["processing", "invoiced", "canceled"], [60, 32, 8])[0]
            order = {
                "order_id": oid,
                "customer_id": self.rng.choice(customer_ids),
                "order_status": status,
                "order_purchase_ts": _ts(purchase),
                "order_delivered_ts": "",
                "order_estimated_delivery_ts": _ts(purchase + timedelta(days=self.rng.randint(7, 21))),
                "updated_at": _ts(purchase),
            }
            out["orders"].append(dict(order))
            if status != "canceled":
                self.open_orders[oid] = order

            total = 0.0
            for item_no in range(1, self.rng.randint(1, 4) + 1):
                product = self.products[self.rng.choice(product_ids)]
                qty = self.rng.randint(1, 3)
                total += qty * product["price"]
                out["order_items"].append({
                    "order_id": oid, "order_item_id": item_no,
                    "product_id": product["product_id"], "quantity": qty,
                    "unit_price": product["price"],
                })
            ptype = self.rng.choices(PAYMENT_TYPES, PAYMENT_WEIGHTS)[0]
            out["payments"].append({
                "order_id": oid, "payment_type": ptype,
                "installments": self.rng.randint(1, 12) if ptype == "credit_card" else 1,
                "payment_value": round(total, 2),
            })

        for table in out:
            out[table] = self._inject_dirt(table, out[table])
        return out

    def _inject_dirt(self, table: str, rows: list[dict]) -> list[dict]:
        """Exact duplicates + casing/whitespace noise, at ``dirty_rate``."""
        result = []
        for row in rows:
            if self.rng.random() < self.dirty_rate:
                dirty = dict(row)
                if table == "orders":
                    dirty["order_status"] = f" {dirty['order_status'].upper()} "
                elif table == "customers":
                    dirty["email"] = dirty["email"].upper()
                    dirty["name"] = f"  {dirty['name']}"
                result.append(dirty)
                result.append(dict(row))  # duplicate of the clean row
            else:
                result.append(row)
        return result


def write_day(out_dir: Path, day: date, data: dict[str, list[dict]]) -> None:
    for table, rows in data.items():
        if not rows:
            continue
        folder = out_dir / table / f"ingest_date={day.isoformat()}"
        folder.mkdir(parents=True, exist_ok=True)
        with open(folder / f"{table}.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=COLUMNS[table])
            writer.writeheader()
            writer.writerows(rows)


def generate(out_dir: str | Path, start: date, days: int, orders_per_day: int,
             seed: int = 42, dirty_rate: float = 0.01, clean: bool = False) -> dict[str, int]:
    out = Path(out_dir)
    if clean and out.exists():
        shutil.rmtree(out)
    gen = EcommerceGenerator(seed=seed, dirty_rate=dirty_rate)
    totals = {t: 0 for t in COLUMNS}
    for i in range(days):
        day = start + timedelta(days=i)
        data = gen.generate_day(day, orders_per_day, first_day=(i == 0))
        write_day(out, day, data)
        for t, rows in data.items():
            totals[t] += len(rows)
    return totals


def main() -> None:
    p = argparse.ArgumentParser(description="Generate synthetic e-commerce CSV drops")
    p.add_argument("--out", default="data/raw")
    p.add_argument("--start-date", default="2025-01-01", help="YYYY-MM-DD")
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--orders-per-day", type=int, default=1000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dirty-rate", type=float, default=0.01)
    p.add_argument("--clean", action="store_true", help="delete the output folder first")
    args = p.parse_args()

    totals = generate(
        args.out, date.fromisoformat(args.start_date), args.days,
        args.orders_per_day, args.seed, args.dirty_rate, args.clean,
    )
    print(f"Wrote {args.days} daily drops to {args.out}")
    for table, n in totals.items():
        print(f"  {table:<12} {n:>9,} rows")


if __name__ == "__main__":
    main()
