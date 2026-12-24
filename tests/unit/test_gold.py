import random
from datetime import datetime, timedelta

import pytest

from medallion import pipeline

from .conftest import customer, item, order, product, returned

BASE = [
    ("products", "I", "2025-01-01 00:00:00", product(1)),
    ("customers", "I", "2025-01-01 00:00:00", customer(1)),
]
T0 = "2025-03-10 12:00:00"
FX = {"2025-01-01": {"INR": 100.0, "USD": 1.25}}


def versions(lake, customer_id=1):
    return lake.rows(
        f"SELECT city, segment, is_current, is_deleted FROM gold.dim_customer WHERE customer_id = {customer_id}"
        " ORDER BY valid_from, valid_to"
    )


def test_two_changes_in_one_batch_both_become_versions(lake):
    lake.add(
        *BASE,
        ("customers", "U", "2025-02-01 00:00:00", customer(1, "Delhi")),
        ("customers", "U", "2025-02-01 00:00:01", customer(1, "Mumbai")),
    )
    assert versions(lake) == [
        ("Pune", "Consumer", False, False),
        ("Delhi", "Consumer", False, False),
        ("Mumbai", "Consumer", True, False),
    ]


def test_an_update_to_an_untracked_column_makes_no_version(lake):
    lake.add(*BASE, ("customers", "U", "2025-02-01 00:00:00", customer(1, phone="1")))
    assert len(versions(lake)) == 1


def test_a_deleted_customer_keeps_history_and_gains_a_deleted_version(lake):
    lake.add(*BASE, ("customers", "D", "2025-02-01 00:00:00", customer(1)))
    assert versions(lake) == [("Pune", "Consumer", False, False), ("Pune", "Consumer", True, True)]


def test_a_clock_that_steps_back_cannot_create_overlaps(lake):
    lake.add(
        *BASE,
        ("customers", "U", "2025-03-01 00:00:00", customer(1, "Delhi")),
        ("customers", "U", "2025-02-01 00:00:00", customer(1, "Mumbai")),
    )
    bad = lake.rows("SELECT * FROM gold.dim_customer WHERE valid_to < valid_from")
    assert bad == [] and versions(lake)[-1][:3] == ("Mumbai", "Consumer", True)


def test_a_late_order_uses_the_city_the_customer_had_then(lake):
    lake.add(*BASE, ("customers", "U", "2025-03-01 00:00:00", customer(1, "Delhi")), fx=FX)
    lake.add(
        ("orders", "I", "2025-03-05 00:00:00", order(1, ts="2025-02-20T10:00:00+00:00")),
        ("order_items", "I", "2025-03-05 00:00:00", item(1)),
        ("orders", "I", "2025-03-05 00:00:00", order(2, ts="2025-03-04T10:00:00+00:00")),
        ("order_items", "I", "2025-03-05 00:00:00", item(2, 2)),
    )
    assert lake.rows("SELECT city, net_revenue_inr FROM gold.q1_revenue_by_month_city ORDER BY 1") == [
        ("Delhi", 200),
        ("Pune", 200),
    ]


def test_an_order_waits_on_the_unknown_customer_until_the_row_is_fixed(lake):
    lake.add(
        BASE[0],
        ("customers", "I", "2025-01-01 00:00:00", customer(1, segment="VIP")),
        ("orders", "I", "2025-03-10 12:00:00", order(1)),
        ("order_items", "I", "2025-03-10 12:00:00", item(1)),
    )
    assert lake.rows("SELECT customer_sk FROM gold.fact_sales") == [("unknown",)]
    lake.add(("customers", "U", "2025-03-11 00:00:00", customer(1)))
    assert lake.rows("SELECT COUNT(*) FROM gold.fact_sales WHERE customer_sk = 'unknown'") == [(0,)]


def test_an_order_waits_on_the_unknown_product_until_the_row_is_fixed(lake):
    lake.add(
        BASE[1],
        ("products", "I", "2025-01-01 00:00:00", product(1, list_price=-1)),
        ("orders", "I", "2025-03-10 12:00:00", order(1)),
        ("order_items", "I", "2025-03-10 12:00:00", item(1)),
    )
    assert lake.rows("SELECT product_id FROM gold.fact_sales") == [(-1,)]
    lake.add(("products", "U", "2025-03-11 00:00:00", product(1)))
    assert lake.rows("SELECT product_id FROM gold.fact_sales") == [(1,)]


def test_a_return_reduces_net_revenue_even_when_it_arrives_before_the_sale(lake):
    lake.add(("returns", "U", "2025-03-20 00:00:00", returned(1)))
    lake.add(
        *BASE,
        ("orders", "I", "2025-03-10 12:00:00", order(1)),
        ("order_items", "I", "2025-03-10 12:00:00", item(1)),
    )
    sql = "SELECT gross_amount, net_amount, margin_amount FROM gold.fact_sales"
    assert lake.rows(sql) == [(200, 100, 40)]
    lake.add(("returns", "U", "2025-03-21 00:00:00", returned(2)))
    assert lake.rows(sql) == [(200, 0, 0)]


@pytest.mark.parametrize("order_of_loading", [(0, 1, 2), (0, 2, 1), (2, 1, 0), (0, 1, 2, 1)])
def test_a_return_moved_to_another_line_leaves_the_first_line_whole(lake, order_of_loading):
    batches = [
        lake.land(
            *BASE,
            ("orders", "I", "2025-03-10 12:00:00", order(1), 1),
            ("order_items", "I", "2025-03-10 12:00:00", item(1), 2),
            ("orders", "I", "2025-03-10 12:00:00", order(2), 3),
            ("order_items", "I", "2025-03-10 12:00:00", item(2, 2), 4),
        ),
        lake.land(("returns", "U", "2025-03-20 00:00:00", returned(1, 1), 1)),
        lake.land(("returns", "U", "2025-03-21 00:00:00", returned(1, 2), 2)),
    ]
    lake.load(*[batches[i] for i in order_of_loading])
    assert lake.rows("SELECT order_item_id, returned_quantity, net_amount FROM gold.fact_sales ORDER BY 1") == [
        (1, 0, 200),
        (2, 1, 100),
    ]


def test_the_largest_amounts_the_source_can_hold_still_load(lake):
    huge = item(1, quantity=2_147_483_647, unit_price=9000000000000000.0, unit_cost=0.0)
    lake.add(*BASE, ("orders", "I", "2025-03-10 12:00:00", order(1)), ("order_items", "I", T0, huge), fx=FX)
    assert lake.rows("SELECT gross_amount FROM gold.fact_sales")[0][0] == 2_147_483_647 * 9_000_000_000_000_000
    assert lake.rows("SELECT net_revenue_inr FROM gold.q5_monthly_revenue")[0][0] > 0


def test_values_that_only_differ_in_where_the_separator_is_are_different(lake):
    lake.add(*BASE, ("customers", "U", "2025-02-01 00:00:00", customer(1, "Pune|A", "Consumer", full_name="X")))
    lake.add(("customers", "U", "2025-02-02 00:00:00", customer(1, "Pune", "Consumer", full_name="X|Pune")))
    lake.add(("customers", "U", "2025-02-03 00:00:00", customer(1, "Pune|Pune", "Consumer", full_name="X")))
    assert len(versions(lake)) == 4


def test_a_deleted_order_leaves_the_fact_table(lake):
    lake.add(
        *BASE,
        ("orders", "I", "2025-03-10 12:00:00", order(1)),
        ("order_items", "I", "2025-03-10 12:00:00", item(1)),
    )
    assert lake.rows("SELECT COUNT(*) FROM gold.fact_sales") == [(1,)]
    lake.add(("order_items", "D", "2025-03-11 00:00:00", item(1)), ("orders", "D", "2025-03-11 00:00:00", order(1)))
    assert lake.rows("SELECT COUNT(*) FROM gold.fact_sales") == [(0,)]


def test_revenue_uses_the_rate_of_the_order_date_and_friday_covers_the_weekend(lake):
    rates = {"2025-03-07": {"INR": 100.0, "USD": 1.25}, "2025-03-10": {"INR": 90.0, "USD": 1.0}}
    changes = [*BASE]
    for i, (day, currency) in enumerate([("2025-03-09", "USD"), ("2025-03-10", "USD"), ("2025-03-10", "EUR")], 1):
        ts = f"{day}T10:00:00+00:00"
        changes += [
            ("orders", "I", "2025-03-11 00:00:00", order(i, ts=ts, currency=currency)),
            ("order_items", "I", "2025-03-11 00:00:00", item(i, i)),
        ]
    lake.add(*changes, fx=rates)
    # Sunday at Friday's rate: 200 USD = 16,000 INR. Monday: 200 USD = 18,000, 200 EUR = 18,000.
    assert lake.rows("SELECT net_revenue_inr, net_revenue_usd FROM gold.q5_monthly_revenue") == [(52000, 600)]


def test_repeat_rate_is_empty_until_the_window_has_passed(lake):
    lake.add(
        *BASE,
        ("customers", "I", "2025-01-01 00:00:00", customer(2)),
        *[
            change
            for i, (who, day) in enumerate(
                [(1, "2025-01-10"), (1, "2025-02-20"), (2, "2025-01-15"), (2, "2025-03-20")], 1
            )
            for change in [
                ("orders", "I", "2025-03-21 00:00:00", order(i, who, f"{day}T10:00:00+00:00")),
                ("order_items", "I", "2025-03-21 00:00:00", item(i, i)),
            ]
        ],
        fx=FX,
    )
    # gaps of 41 and 64 days, 64 days of data after the youngest first order
    assert lake.rows("SELECT * FROM gold.q2_repeat_purchase_rate")[0][1:] == (2, 0, 50, None)


def test_segment_change_spend_splits_at_the_change(lake):
    days = ["2025-01-02", "2025-05-01", "2025-06-10", "2025-06-20", "2025-07-01", "2025-12-01"]
    changes = [*BASE, ("customers", "U", "2025-06-15 00:00:00", customer(1, segment="Enterprise"))]
    for i, day in enumerate(days, 1):
        changes += [
            ("orders", "I", "2025-12-02 00:00:00", order(i, ts=f"{day}T10:00:00+00:00")),
            ("order_items", "I", "2025-12-02 00:00:00", item(i, i, quantity=i)),
        ]
    lake.add(*changes, fx=FX)
    # before: orders 2 and 3; after: orders 4 and 5; the first and last are outside the 90 days
    assert lake.rows("SELECT * FROM gold.q4_segment_change_spend") == [("Consumer", "Enterprise", 1, 500, 900)]


def test_the_financial_year_starts_in_april(lake):
    assert lake.rows(
        "SELECT financial_year, financial_quarter FROM gold.dim_date"
        " WHERE date_day IN (DATE '2026-03-31', DATE '2026-04-01') ORDER BY date_day"
    ) == [("FY2025-26", 4), ("FY2026-27", 1)]
    assert lake.rows("SELECT COUNT(*), COUNT(DISTINCT date_day) FROM gold.dim_date") == [(9131, 9131)]


# --- the property that matters: order of arrival, replays and rebuilds change nothing -----------


def random_history(rng: random.Random) -> list[tuple]:
    """Changes in commit order. Includes bad rows, no-op updates, deletes and late orders."""
    now, changes = datetime(2025, 1, 1), []
    for i in range(1, 4):
        changes.append(("products", "I", str(now), product(i)))
    live, next_order = {}, 1
    for _ in range(140):
        now += timedelta(hours=rng.randint(1, 60))
        kind, who = rng.random(), rng.randint(1, 8)
        if kind < 0.5:
            city = rng.choice(["Pune", "Delhi", "Mumbai"])
            segment = rng.choice(["Consumer", "Enterprise", "Consumer", "bad"])
            op = "D" if live.get(who) and rng.random() < 0.15 else ("U" if live.get(who) else "I")
            live[who] = op != "D"
            changes.append(("customers", op, str(now), customer(who, city, segment)))
        elif kind < 0.85:
            ts = (now - timedelta(hours=rng.choice([0, 0, 100, 900]))).isoformat() + "+00:00"
            amount = rng.choice([200.0, 200.0, 200.0, -1])
            changes.append(("orders", "I", str(now), order(next_order, who, ts, amount=amount)))
            changes.append(("order_items", "I", str(now), item(next_order, next_order, rng.randint(1, 3))))
            next_order += 1
        elif next_order > 1:
            target = rng.randrange(1, next_order)
            changes.append(("returns", "U", str(now), returned(target, target)))
    return [(*change, sequence) for sequence, change in enumerate(changes, 1)]


# The logic is shared, so many seeds run on DuckDB; one on the emulator proves the dialect.
SEEDS = [("duckdb", seed) for seed in range(8)] + [("snowflake-emulated", 0)]
random_histories = pytest.mark.parametrize("lake, seed", SEEDS, indirect=["lake"])


def load_history(lake, seed: int, batches: int = 4) -> tuple[list[str], dict]:
    history = random_history(random.Random(seed))
    size = -(-len(history) // batches)
    landed = [lake.land(*history[i : i + size]) for i in range(0, len(history), size)]
    lake.load(*landed)
    expected = lake.gold()
    assert len(expected["fact_sales"]) > 20 and len(expected["dim_customer"]) > 15
    return landed, expected


@random_histories
def test_replaying_any_past_batch_changes_nothing_in_gold(lake, seed):
    batches, expected = load_history(lake, seed)
    for batch in batches:
        lake.load(batch)
        assert lake.gold() == expected


@random_histories
def test_a_rebuild_from_bronze_gives_the_same_gold(lake, seed):
    _, expected = load_history(lake, seed)
    pipeline.rebuild(lake.platform, lake.landing, cache=lake.folder / "cache")
    assert lake.gold() == expected


@random_histories
def test_batches_loaded_out_of_order_give_the_same_gold(lake, seed):
    batches, expected = load_history(lake, seed)
    lake.empty()
    order = batches[::-1] if seed == 0 else random.Random(seed).sample(batches, len(batches))
    lake.load(*order)
    assert lake.gold() == expected


@random_histories
def test_scd2_agrees_with_a_plain_python_reading_of_the_history(lake, seed):
    """An independent oracle: walk the changes and remember what each customer looked like."""
    history = random_history(random.Random(100 + seed))
    size = -(-len(history) // 4)
    for i in range(0, len(history), size):
        lake.add(*history[i : i + size])

    accepted = [
        (datetime.fromisoformat(at), op, p)
        for table, op, at, p, _ in history
        if table == "customers" and (op == "D" or p["segment"] != "bad")
    ]
    facts = lake.rows(
        "SELECT f.customer_id, f.order_ts, d.city, d.segment, d.is_deleted FROM gold.fact_sales AS f"
        " INNER JOIN gold.dim_customer AS d ON f.customer_sk = d.customer_sk"
    )
    assert len(facts) > 20
    for customer_id, order_ts, city, segment, is_deleted in facts:
        mine = [c for c in accepted if c[2]["customer_id"] == customer_id]
        if not mine:
            assert city == "Unknown"
            continue
        # before the first known change, the first known state applies
        _, op, state = ([c for c in mine if c[0] <= order_ts] or mine[:1])[-1]
        assert (city, segment, is_deleted) == (state["city"], state["segment"], op == "D")
