"""Plays a retailer's trading history into Postgres, one simulated day at a time.

Everything random comes from (seed, day), so the same seed gives the same business data. It makes
bad data from the first day: missing and unknown values, late orders, corrections, deletes,
updates that change nothing, and customers who change twice in one transaction.
"""

import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

import psycopg

from .config import pg_dsn

CITIES = ["Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Chennai", "Pune", "Kolkata", "Ahmedabad", "Mysuru"]
SEGMENTS = ["Consumer", "Small Business", "Enterprise"]
CATEGORIES = ["Footwear", "Apparel", "Electronics", "Home", "Grocery"]
FIRST = [
    "Asha",
    "Ravi",
    "Meera",
    "Arjun",
    "Divya",
    "Kiran",
    "Sana",
    "Vikram",
    "Leela",
    "Imran",
    "Tara",
    "Joseph",
]
LAST = ["Rao", "Sharma", "Iyer", "Khan", "Patel", "Das", "Nair", "Singh", "Shetty", "Fernandes", "Gupta"]
INR_PER = {"INR": 1.0, "USD": 88.0, "EUR": 101.0}


@dataclass(frozen=True)
class Profile:
    customers: int
    products: int
    orders_per_day: int
    days: int


PROFILES = {
    "tiny": Profile(400, 60, 40, 130),
    "small": Profile(5_000, 500, 150, 240),
    "full": Profile(50_000, 5_000, 930, 540),
}


class Simulator:
    def __init__(self, dsn: str | None = None):
        self.conn = psycopg.connect(dsn or pg_dsn())

    def __enter__(self) -> "Simulator":
        return self

    def __exit__(self, *_: object) -> None:
        self.conn.close()

    # --- lifecycle -----------------------------------------------------------------------------

    def seed(self, profile: str = "small", seed: int = 42, start: date = date(2025, 6, 1)) -> None:
        shape = PROFILES[profile]
        with self.conn.transaction():
            self.conn.execute(
                "CREATE SCHEMA IF NOT EXISTS sim; CREATE TABLE IF NOT EXISTS sim.state"
                " (seed int, orders_per_day int, next_day date)"
            )
            if self.conn.execute("SELECT 1 FROM sim.state").fetchone():
                raise SystemExit(
                    "Already seeded. Use `medallion simulate`, or run `docker compose down -v` and delete .data/."
                )
            self.conn.execute("INSERT INTO sim.state VALUES (%s, %s, %s)", (seed, shape.orders_per_day, start))
            self._clock(start, 0)
            rng = random.Random(f"{seed}:seed")
            stamp = self._at(start, 0)
            self._copy("customers", [self._customer(rng, i, stamp) for i in range(1, shape.customers + 1)])
            self._copy("products", [self._product(rng, i, stamp) for i in range(1, shape.products + 1)])

    def run(self, days: int) -> date:
        """Simulate the next `days` days and return the last one."""
        with self.conn.transaction():
            seed, per_day, day = self.conn.execute("SELECT * FROM sim.state").fetchone()
            ids = lambda sql: [r[0] for r in self.conn.execute(sql)]  # noqa: E731
            customers = ids("SELECT customer_id FROM shop.customers ORDER BY 1")
            products = self.conn.execute("SELECT product_id, list_price FROM shop.products ORDER BY 1").fetchall()
            next_id = {
                t: self.conn.execute(f"SELECT COALESCE(MAX({k}), 0) + 1 FROM shop.{t}").fetchone()[0]
                for t, k in [
                    ("customers", "customer_id"),
                    ("orders", "order_id"),
                    ("order_items", "order_item_id"),
                ]
            }
        for _ in range(days):
            rng = random.Random(f"{seed}:{day}")
            with self.conn.transaction():
                self._clock(day, 6)
                self._morning(rng, day, customers, next_id, per_day)
            with self.conn.transaction():
                self._clock(day, 23)
                self._evening(rng, day, customers, products, next_id, per_day)
                day += timedelta(days=1)
                self.conn.execute("UPDATE sim.state SET next_day = %s", (day,))
        return day - timedelta(days=1)

    def move_customer(self, customer_id: int, city: str) -> None:
        """One visible change for the demo, on the simulated clock."""
        with self.conn.transaction():
            day = self.conn.execute("SELECT next_day FROM sim.state").fetchone()[0]
            self._clock(day, 1)
            done = self.conn.execute(
                "UPDATE shop.customers SET city = %s, updated_at = cdc.clock() WHERE customer_id = %s",
                (city, customer_id),
            )
            if done.rowcount != 1:
                raise SystemExit(f"customer {customer_id} not found")

    # --- one day -------------------------------------------------------------------------------

    def _morning(self, rng: random.Random, day: date, customers: list, next_id: dict, per_day: int) -> None:
        run, stamp = self.conn.execute, self._at(day, 6)

        # Yesterday's clerks fix half of the bad rows entered two days ago.
        run(
            "UPDATE shop.orders SET currency = COALESCE(NULLIF(currency, 'XXX'), 'INR'), amount = ABS(amount),"
            " updated_at = %s WHERE order_ts >= %s AND order_ts < %s AND order_id %% 2 = 0"
            " AND (currency IS NULL OR currency = 'XXX' OR amount < 0)",
            (stamp, self._at(day - timedelta(days=2), 0), self._at(day - timedelta(days=1), 0)),
        )
        run(
            "UPDATE shop.customers SET segment = 'Consumer', updated_at = %s"
            " WHERE segment = 'unknown' AND customer_id %% 2 = 0",
            (stamp,),
        )

        for customer_id in rng.sample(customers, max(2, len(customers) // 800)):
            for _ in range(2 if rng.random() < 0.1 else 1):
                kind = rng.random()
                if kind < 0.45:
                    change, value = "city = %s", rng.choice(CITIES)
                elif kind < 0.90:
                    change, value = "segment = %s", rng.choice(SEGMENTS)
                elif kind < 0.95:
                    change, value = "phone = %s", self._phone(rng)
                else:  # an update that changes nothing we track
                    change, value = "email = COALESCE(email, %s)", "none@example.com"
                run(
                    f"UPDATE shop.customers SET {change}, updated_at = %s WHERE customer_id = %s",
                    (value, stamp, customer_id),
                )

        arrivals = []
        for _ in range(max(1, per_day // 40)):
            row = self._customer(rng, next_id["customers"], stamp)
            if rng.random() < 0.03:
                row = (*row[:5], "unknown", *row[6:])
            arrivals.append(row)
            customers.append(next_id["customers"])
            next_id["customers"] += 1
        self._copy("customers", arrivals)

        if rng.random() < 0.3:  # erasure request
            gone = customers.pop(rng.randrange(len(customers)))
            run("DELETE FROM shop.customers WHERE customer_id = %s", (gone,))

        run(
            "UPDATE shop.products SET list_price = ROUND(list_price * %s::numeric, 2), updated_at = %s"
            " WHERE product_id %% 499 = %s",
            (rng.choice([0.95, 1.05, 1.1]), stamp, day.toordinal() % 499),
        )

    def _evening(
        self, rng: random.Random, day: date, customers: list, products: list, next_id: dict, per_day: int
    ) -> None:
        run, stamp = self.conn.execute, self._at(day, 23)
        orders, items = [], []
        volume = int(per_day * (1.25 if day.weekday() >= 5 else 0.95) * rng.uniform(0.9, 1.1))
        for _ in range(volume):
            order_id = next_id["orders"]
            next_id["orders"] += 1
            customer_id = customers[int(len(customers) * rng.random() ** 2)]
            currency = "INR" if customer_id % 10 else ("USD" if customer_id % 30 else "EUR")
            ordered = day - timedelta(days=rng.randint(1, 5) if rng.random() < 0.01 else 0)
            order_ts = self._at(ordered, 0) + timedelta(seconds=rng.randrange(82_000))
            amount = 0.0
            for _ in range(rng.choice([1, 1, 2, 2, 3])):
                product_id, price = products[int(len(products) * rng.random() ** 2)]
                unit_price = round(float(price) * rng.uniform(0.9, 1.0) / INR_PER[currency], 2)
                unit_cost = round(unit_price * (0.55 + product_id % 30 / 100), 2)
                quantity = rng.choice([1, 1, 1, 2, 3])
                amount += quantity * unit_price
                if rng.random() < 0.001:
                    quantity = 0
                items.append((next_id["order_items"], order_id, product_id, quantity, unit_price, unit_cost, stamp))
                next_id["order_items"] += 1
            order = [order_id, customer_id, order_ts, "placed", currency, round(amount, 2), stamp]
            if rng.random() < 0.004:
                column, value = rng.choice(
                    [(5, -order[5]), (4, "XXX"), (4, None), (1, None), (2, order_ts + timedelta(days=400))]
                )
                order[column] = value
            orders.append(tuple(order))
        self._copy("orders", orders)
        self._copy("order_items", items)

        shipped, purge, returned = (day - timedelta(days=n) for n in (3, 1, 10))
        run(
            "UPDATE shop.orders SET status = CASE WHEN order_id %% 25 = 0 THEN 'cancelled' ELSE 'delivered' END,"
            " updated_at = %s WHERE order_ts >= %s AND order_ts < %s AND status = 'placed'",
            (stamp, self._at(shipped, 0), self._at(shipped + timedelta(days=1), 0)),
        )
        run(  # test orders that staff remove the next day; their items go too
            "DELETE FROM shop.orders WHERE order_ts >= %s AND order_ts < %s AND order_id %% 500 = 7",
            (self._at(purge, 0), self._at(purge + timedelta(days=1), 0)),
        )
        run(
            "INSERT INTO partner.returns (return_id, order_item_id, quantity, reason, returned_at)"
            " SELECT i.order_item_id, i.order_item_id, 1, CASE WHEN p.category = 'Footwear' THEN 'size'"
            " ELSE 'changed mind' END, %s FROM shop.order_items i JOIN shop.orders o USING (order_id)"
            " JOIN shop.products p USING (product_id) WHERE o.order_ts >= %s AND o.order_ts < %s"
            " AND o.status = 'delivered' AND i.quantity > 0"
            " AND i.order_item_id * 7919 %% 100 < CASE WHEN p.category = 'Footwear' THEN 12 ELSE 4 END"
            " ORDER BY i.order_item_id",
            (stamp, self._at(returned, 0), self._at(returned + timedelta(days=1), 0)),
        )

    # --- helpers -------------------------------------------------------------------------------

    @staticmethod
    def _at(day: date, hour: int) -> datetime:
        return datetime.combine(day, time(hour), UTC)

    def _clock(self, day: date, hour: int) -> None:
        self.conn.execute("SELECT set_config('shop.sim_now', %s, true)", (self._at(day, hour).isoformat(),))

    def _copy(self, table: str, rows: list[tuple]) -> None:
        with self.conn.cursor() as cursor, cursor.copy(f"COPY shop.{table} FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)

    @staticmethod
    def _phone(rng: random.Random) -> str:
        return f"+91-00000-{rng.randrange(100_000):05d}"

    def _customer(self, rng: random.Random, i: int, stamp: datetime) -> tuple:
        name = f"{rng.choice(FIRST)} {rng.choice(LAST)}"
        email = f"{name.split()[0].lower()}.{i}@example.com"
        segment = rng.choices(SEGMENTS, [70, 22, 8])[0]
        return (i, name, email, self._phone(rng), rng.choice(CITIES), segment, stamp, stamp)

    @staticmethod
    def _product(rng: random.Random, i: int, stamp: datetime) -> tuple:
        category = CATEGORIES[i % len(CATEGORIES)]
        return (
            i,
            f"SKU-{i:05d}",
            f"{category} item {i}",
            category,
            round(rng.uniform(150, 9000), 2),
            True,
            stamp,
        )
