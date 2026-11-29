"""OLTP workload for the source database: an online store's orders system.

Deterministic (seeded) so tests can re-run it. Each phase is a sequence of real transactions:

  phase 1  seed customers + products, then orders placed, paid, shipped, delivered, cancelled
           (cancellations delete order lines), price changes, customer moves
  phase 2  the hard cases for CDC:
           - schema change: ADD COLUMN, then backfill with UPDATEs (ALTER ... DEFAULT alone
             rewrites rows without emitting change events, so the lake would never see it)
           - a rolled-back transaction (must never reach the lake)
           - GDPR erasure: deleting a customer cascades to their orders and order lines
           - one large transaction (category-wide price increase)
           - a primary-key update
           - updates that leave a large (TOASTed) column unchanged
"""

from __future__ import annotations

import random
import string
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import psycopg2

from cdc_lake.config import Config

DDL = """
CREATE TABLE customers (
    id          bigserial PRIMARY KEY,
    email       text NOT NULL UNIQUE,
    full_name   text NOT NULL,
    city        text,
    state       char(2),
    created_at  timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL
);
ALTER TABLE customers REPLICA IDENTITY FULL;  -- full before-images for the audit trail

CREATE TABLE products (
    id           serial PRIMARY KEY,
    sku          text NOT NULL UNIQUE,
    name         text NOT NULL,
    category     text NOT NULL,
    price        numeric(10,2) NOT NULL CHECK (price > 0),
    description  text,            -- large: stored out of line (TOAST)
    active       boolean NOT NULL DEFAULT true,
    updated_at   timestamptz NOT NULL
);

CREATE TABLE orders (
    id           bigserial PRIMARY KEY,
    customer_id  bigint NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
    status       text NOT NULL,
    total        numeric(12,2) NOT NULL DEFAULT 0,
    created_at   timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL
);

CREATE TABLE order_items (
    id          bigserial PRIMARY KEY,
    order_id    bigint NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id  int NOT NULL REFERENCES products(id),
    quantity    int NOT NULL CHECK (quantity > 0),
    unit_price  numeric(10,2) NOT NULL
);
"""

CITIES = [
    ("Charlotte", "NC"),
    ("Atlanta", "GA"),
    ("Austin", "TX"),
    ("Denver", "CO"),
    ("Seattle", "WA"),
    ("Chicago", "IL"),
    ("Boston", "MA"),
    ("Phoenix", "AZ"),
]
CATEGORIES = ["ELECTRONICS", "HOME", "OUTDOOR", "BOOKS", "TOYS", "GROCERY"]
NEXT_STATUS = {"PLACED": "PAID", "PAID": "SHIPPED", "SHIPPED": "DELIVERED"}
START = {1: datetime(2025, 6, 1, 8, tzinfo=UTC), 2: datetime(2025, 6, 4, 8, tzinfo=UTC)}


def _admin_dsn(dsn: str) -> str:
    parts = [p for p in dsn.split() if not p.startswith("dbname=")]
    return " ".join(parts + ["dbname=postgres"])


def _dbname(dsn: str) -> str:
    return next(p.split("=", 1)[1] for p in dsn.split() if p.startswith("dbname="))


def setup_source(cfg: Config) -> None:
    """(Re)create the source database and its tables."""
    admin = psycopg2.connect(_admin_dsn(cfg.dsn))
    admin.autocommit = True
    db = _dbname(cfg.dsn)
    with admin.cursor() as cur:
        cur.execute("SELECT slot_name FROM pg_replication_slots WHERE database = %s", (db,))
        for (slot,) in cur.fetchall():
            cur.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
        cur.execute(f'DROP DATABASE IF EXISTS "{db}" WITH (FORCE)')
        cur.execute(f'CREATE DATABASE "{db}"')
    admin.close()
    conn = psycopg2.connect(cfg.dsn)
    with conn, conn.cursor() as cur:
        cur.execute(DDL)
    conn.close()


class Workload:
    def __init__(self, cfg: Config, seed: int = 11):
        self.cfg = cfg
        self.rng = random.Random(seed)
        self.conn = psycopg2.connect(cfg.dsn, options="-c TimeZone=UTC")
        with self.conn, self.conn.cursor() as cur:
            cur.execute("SELECT setseed(%s)", (seed / 1000,))  # makes ORDER BY random() repeatable
        self.clock = START[1]
        self.stats: dict[str, int] = {}

    def _tick(self) -> datetime:
        self.clock += timedelta(seconds=self.rng.randint(20, 160))
        return self.clock

    def _count(self, key: str, n: int = 1) -> None:
        self.stats[key] = self.stats.get(key, 0) + n

    def _ids(self, cur, sql: str) -> list[Any]:
        cur.execute(sql)
        return [r[0] for r in cur.fetchall()]

    # ------------------------------------------------------------ operations
    def new_customer(self, cur) -> None:
        city, state = self.rng.choice(CITIES)
        n = self.stats.get("customers_created", 0) + 1
        ts = self._tick()
        cur.execute(
            "INSERT INTO customers (email, full_name, city, state, created_at, updated_at) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (f"customer{n:05d}@example.com", f"Customer {n:05d}", city, state, ts, ts),
        )
        self._count("customers_created")

    def new_product(self, cur) -> None:
        n = self.stats.get("products_created", 0) + 1
        desc = "".join(self.rng.choices(string.ascii_letters + string.digits, k=6000))  # > TOAST threshold
        cur.execute(
            "INSERT INTO products (sku, name, category, price, description, updated_at) VALUES (%s,%s,%s,%s,%s,%s)",
            (
                f"SKU-{n:05d}",
                f"Product {n:05d}",
                self.rng.choice(CATEGORIES),
                Decimal(self.rng.randint(299, 49999)) / 100,
                desc,
                self._tick(),
            ),
        )
        self._count("products_created")

    def new_order(self, cur) -> None:
        customer = self.rng.choice(self._ids(cur, "SELECT id FROM customers"))
        ts = self._tick()
        cur.execute(
            "INSERT INTO orders (customer_id, status, created_at, updated_at) VALUES (%s,'PLACED',%s,%s) RETURNING id",
            (customer, ts, ts),
        )
        order_id = cur.fetchone()[0]
        cur.execute("SELECT id, price FROM products WHERE active ORDER BY random() LIMIT %s", (self.rng.randint(1, 4),))
        for pid, price in cur.fetchall():
            cur.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) VALUES (%s,%s,%s,%s)",
                (order_id, pid, self.rng.randint(1, 3), price),
            )
        cur.execute(
            "UPDATE orders SET total = (SELECT coalesce(sum(quantity * unit_price), 0) FROM order_items "
            "WHERE order_id = %s) WHERE id = %s",
            (order_id, order_id),
        )
        self._count("orders_placed")

    def advance_order(self, cur) -> None:
        cur.execute(
            "SELECT id, status FROM orders WHERE status IN ('PLACED','PAID','SHIPPED') ORDER BY random() LIMIT 1"
        )
        row = cur.fetchone()
        if row:
            cur.execute(
                "UPDATE orders SET status = %s, updated_at = %s WHERE id = %s",
                (NEXT_STATUS[row[1]], self._tick(), row[0]),
            )
            self._count("orders_advanced")

    def cancel_order(self, cur) -> None:
        cur.execute("SELECT id FROM orders WHERE status IN ('PLACED','PAID') ORDER BY random() LIMIT 1")
        row = cur.fetchone()
        if row:
            cur.execute("DELETE FROM order_items WHERE order_id = %s", row)
            cur.execute(
                "UPDATE orders SET status = 'CANCELLED', total = 0, updated_at = %s WHERE id = %s",
                (self._tick(), row[0]),
            )
            self._count("orders_cancelled")

    def change_price(self, cur) -> None:
        # description is untouched -> pgoutput sends it as "unchanged TOAST", not the value
        cur.execute(
            "UPDATE products SET price = round(price * %s, 2), updated_at = %s "
            "WHERE id = (SELECT id FROM products ORDER BY random() LIMIT 1)",
            (Decimal(self.rng.choice(["0.90", "0.95", "1.05", "1.10"])), self._tick()),
        )
        self._count("price_changes")

    def move_customer(self, cur) -> None:
        city, state = self.rng.choice(CITIES)
        cur.execute(
            "UPDATE customers SET city = %s, state = %s, updated_at = %s "
            "WHERE id = (SELECT id FROM customers ORDER BY random() LIMIT 1)",
            (city, state, self._tick()),
        )
        self._count("customer_moves")

    def _random_txn(self, cur) -> None:
        r = self.rng.random()
        if r < 0.55:
            self.new_order(cur)
        elif r < 0.75:
            self.advance_order(cur)
        elif r < 0.80:
            self.cancel_order(cur)
        elif r < 0.88:
            self.change_price(cur)
        elif r < 0.95:
            self.move_customer(cur)
        else:
            self.new_customer(cur)

    def _txns(self, n: int) -> None:
        for _ in range(n):
            with self.conn, self.conn.cursor() as cur:
                self._random_txn(cur)

    # ------------------------------------------------------------ phases
    def phase1(self, customers: int = 300, products: int = 120, txns: int = 1500) -> dict[str, int]:
        self.clock = START[1]
        with self.conn, self.conn.cursor() as cur:
            for _ in range(customers):
                self.new_customer(cur)
            for _ in range(products):
                self.new_product(cur)
        self._txns(txns)
        return self.stats

    def phase2(self, txns: int = 1000) -> dict[str, int]:
        self.clock = START[2]
        self.rng.random()
        with self.conn, self.conn.cursor() as cur:  # schema change, then backfill so CDC sees it
            cur.execute("ALTER TABLE customers ADD COLUMN loyalty_tier text")
        with self.conn, self.conn.cursor() as cur:
            cur.execute(
                "UPDATE customers SET loyalty_tier = CASE WHEN id %% 10 = 0 THEN 'GOLD' "
                "WHEN id %% 3 = 0 THEN 'SILVER' ELSE 'BRONZE' END, updated_at = %s",
                (self._tick(),),
            )
            self._count("loyalty_backfilled", cur.rowcount)
        self._txns(txns // 2)

        cur = self.conn.cursor()  # rolled back: must never reach the lake
        cur.execute(
            "INSERT INTO customers (email, full_name, created_at, updated_at) "
            "VALUES ('rollback@example.com', 'Never Committed', now(), now())"
        )
        self.conn.rollback()
        self._count("rolled_back_txns")

        with self.conn, self.conn.cursor() as cur:  # GDPR erasure, cascades
            for cid in self._ids(cur, "SELECT customer_id FROM orders GROUP BY 1 ORDER BY count(*) DESC, 1 LIMIT 3"):
                cur.execute("DELETE FROM customers WHERE id = %s", (cid,))
                self._count("customers_erased")

        with self.conn, self.conn.cursor() as cur:  # one large transaction
            cur.execute(
                "UPDATE products SET price = round(price * 1.05, 2), updated_at = %s WHERE category = %s",
                (self._tick(), "ELECTRONICS"),
            )
            self._count("bulk_price_rows", cur.rowcount)

        with self.conn, self.conn.cursor() as cur:  # primary-key change
            cur.execute("UPDATE order_items SET id = id + 1000000 WHERE id = (SELECT min(id) FROM order_items)")
            self._count("pk_changes", cur.rowcount)

        self._txns(txns - txns // 2)
        return self.stats

    def close(self) -> None:
        self.conn.close()
