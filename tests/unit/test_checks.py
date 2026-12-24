"""A data test that cannot fail is worthless, so each group is shown to catch real damage."""

from datetime import datetime, timedelta

import pytest

from medallion.checks import definitions, run_checks

from .conftest import customer, item, order, product, returned

NOW = datetime(2026, 1, 1, 1)
T, TOMORROW = "2026-01-01 00:40:00", "2026-01-02T00:00:00Z"
DAMAGE = {
    "customer_changes_unique": "INSERT INTO silver.customer_changes SELECT * FROM silver.customer_changes",
    "customer_changes_key_not_null": "UPDATE silver.customer_changes SET sequence_no = NULL",
    "orders_unique": "INSERT INTO silver.orders SELECT * FROM silver.orders",
    "orders_key_not_null": "UPDATE silver.orders SET order_id = NULL WHERE order_id = 1",
    "order_items_unique": "INSERT INTO silver.order_items SELECT * FROM silver.order_items",
    "order_items_key_not_null": "UPDATE silver.order_items SET order_item_id = NULL",
    "returns_unique": "INSERT INTO silver.returns SELECT * FROM silver.returns",
    "returns_key_not_null": "UPDATE silver.returns SET return_id = NULL",
    "dim_customer_unique": "INSERT INTO gold.dim_customer SELECT * FROM gold.dim_customer",
    "dim_customer_key_not_null": "UPDATE gold.dim_customer SET customer_sk = NULL",
    "fact_sales_unique": "INSERT INTO gold.fact_sales SELECT * FROM gold.fact_sales",
    "fact_sales_key_not_null": "UPDATE gold.fact_sales SET order_item_id = NULL",
    "fact_to_customer": "DELETE FROM gold.dim_customer WHERE customer_id = 1",
    "fact_to_product": "DELETE FROM gold.dim_product WHERE product_id = 1",
    "fact_to_date": "DELETE FROM gold.dim_date",
    "fact_to_exactly_one_exchange_rate": "DELETE FROM silver.fx_rates",
    "items_to_orders": "DELETE FROM silver.orders WHERE order_id = 1",
    "items_to_products": "DELETE FROM silver.products",
    "order_status_known": "UPDATE silver.orders SET status = NULL",
    "order_currency_known": "UPDATE silver.orders SET currency = 'GBP'",
    "change_operation_known": "UPDATE silver.customer_changes SET op = 'X'",
    "customer_segment_known": "UPDATE gold.dim_customer SET segment = 'VIP'",
    "order_amount_not_negative": "UPDATE silver.orders SET amount = -1",
    "fact_quantity_positive": "UPDATE gold.fact_sales SET returned_quantity = quantity + 1",
    "exchange_rate_positive": "UPDATE silver.fx_rates SET rate = 0",
    "one_current_version": "UPDATE gold.dim_customer SET is_current = FALSE",
    "no_gaps": "UPDATE gold.dim_customer SET valid_to = valid_to - INTERVAL '1 day' WHERE NOT is_current",
    "no_overlaps": "UPDATE gold.dim_customer SET valid_to = valid_to + INTERVAL '1 day' WHERE NOT is_current",
    "fact_matches_one_version": "UPDATE gold.fact_sales SET customer_sk = 'unknown'",
    "row_count_customers": "DELETE FROM silver.customer_changes",
    "row_count_products": "DELETE FROM silver.products",
    "row_count_orders": "DELETE FROM silver.orders WHERE order_id = 1",
    "row_count_order_items": "DELETE FROM silver.order_items",
    "daily_order_amount": "UPDATE silver.orders SET amount = amount + 0.01 WHERE order_id = 1",
    "key_hash_order_items": "UPDATE silver.order_items SET order_item_id = 99 WHERE order_item_id = 1",
    "shop_extracted_within_26_hours": "UPDATE ops.batch_sources SET status = 'failed' WHERE source = 'shop'",
    "partner_extracted_within_26_hours": "UPDATE ops.batch_sources SET status = 'failed' WHERE source = 'partner'",
    "fx_extracted_within_26_hours": "UPDATE ops.batch_sources SET status = 'failed' WHERE source = 'fx'",
    "daily_volume_in_normal_band": "DELETE FROM silver.orders WHERE order_id > 45",
    "item_value": "UPDATE silver.order_items SET unit_price = 1",
    "orders_by_status": "UPDATE silver.orders SET status = 'cancelled'",
    "fact_matches_silver": "DELETE FROM gold.fact_sales WHERE order_item_id = 7",
    "dim_product_matches_silver": "UPDATE gold.dim_product SET name = 'X' WHERE product_id = 1",
    "current_customer_matches_silver": "UPDATE gold.dim_customer SET city = 'X' WHERE customer_id = 1 AND is_current",
    "shop_changes_not_held_back": "INSERT INTO ops.source_totals VALUES ('b000001', 'held_back_hours', 'all', 13)",
    "reconciled_in_the_last_7_days": "UPDATE ops.batches SET totals_consistent = FALSE",
    "orders_priced_with_recent_rates": "UPDATE silver.fx_rates SET rate_date = DATE '2025-01-01'",
    "returns_have_an_order_line": "DELETE FROM silver.order_items",
    "no_table_mostly_rejected": "UPDATE ops.batch_tables SET new_rows = 9, new_rejected = 9",
    "rebuild_finished": "INSERT INTO ops.run_log (pipeline, status, batch_id, started_at)"
    " VALUES ('rebuild', 'started', 'b000002', '2026-01-01 00:00:00')",
    "every_reject_names_a_rule": "UPDATE quarantine.rejected_rows SET failed_rules = ''",
}


def healthy(lake):
    """Twelve days with four orders a day, one customer who moved, one return, one rejected order."""
    changes = [
        ("products", "I", "2025-01-01 00:00:00", product(1)),
        ("customers", "I", "2025-01-01 00:00:00", customer(1)),
        ("customers", "U", "2025-03-05 00:00:00", customer(1, "Delhi")),
        ("returns", "U", "2025-03-20 00:00:00", returned(1)),
    ]
    totals = {}
    for i in range(1, 49):
        day = datetime(2025, 3, 1) + timedelta(days=(i - 1) // 4)
        ts = f"{day.date()}T10:00:00+00:00"
        amount = -5 if i == 2 else 200
        totals[str(day.date())] = totals.get(str(day.date()), 0) + amount
        changes.append(("orders", "I", str(day + timedelta(hours=12)), order(i, ts=ts, amount=amount)))
        changes.append(("order_items", "I", str(day + timedelta(hours=12)), item(i, i)))
    lake.add(*changes, fx={"2025-01-01": {"INR": 100.0, "USD": 1.25}, "2025-03-10": {"INR": 100.0, "USD": 1.25}})
    metrics = [("rows_customers", 1), ("rows_products", 1), ("rows_orders", 48), ("rows_order_items", 48)]
    metrics += [("key_hash_order_items", sum(i * i for i in range(1, 49))), ("item_value", 48 * 200)]
    lake.rows("DELETE FROM ops.source_totals")
    for metric, value in metrics:
        lake.rows(f"INSERT INTO ops.source_totals VALUES ('b000001', '{metric}', 'all', {value})")
    for day, value in totals.items():
        lake.rows(f"INSERT INTO ops.source_totals VALUES ('b000001', 'daily_amount', '{day}', {value})")
    lake.rows("INSERT INTO ops.source_totals VALUES ('b000001', 'orders_by_status', 'delivered', 48)")
    lake.rows("UPDATE ops.batches SET totals_consistent = TRUE")


def test_there_are_fifty_one_and_each_has_a_damage_case():
    names = [c["name"] for c in definitions()]
    assert len(names) == 51 and set(names) == set(DAMAGE)
    assert {c.get("severity", "gate") for c in definitions()} == {"gate", "alert", "warn"}


WRONG_ANSWERS = [
    "DELETE FROM gold.fact_sales",
    "DELETE FROM gold.fact_sales WHERE order_item_id > 24",
    "UPDATE gold.fact_sales SET net_amount = 0",
    "UPDATE gold.fact_sales SET returned_quantity = 0, net_amount = gross_amount",
    "UPDATE gold.fact_sales SET currency = 'USD'",
    "DELETE FROM silver.returns",
    "DELETE FROM gold.dim_product WHERE product_id = 1",
    "UPDATE silver.order_items SET unit_price = unit_price * 10",
]


@pytest.mark.parametrize("damage", WRONG_ANSWERS)
def test_wrong_answers_are_never_let_through(lake, damage):
    if lake.platform.name != "duckdb":
        pytest.skip("each query already runs on the emulator above")
    healthy(lake)
    lake.rows(damage)
    assert [r.name for r in run_checks(lake.platform, NOW) if r.status == "fail" and r.severity == "gate"]


def test_ordinary_days_pass(lake):
    """An order this morning, one dated tomorrow, a deleted product with old sales."""
    healthy(lake)
    this_morning = [("orders", "I", T, order(i, ts=ts)) for i, ts in [(90, "2026-01-01T00:30:00Z"), (91, TOMORROW)]]
    lake.add(*this_morning, ("products", "D", T, product(1)), fx={"2025-12-31": {"INR": 100.0, "USD": 1.25}})
    assert [r for r in run_checks(lake.platform, NOW) if r.status == "fail"] == []


def test_a_healthy_lake_passes_and_every_test_catches_its_damage(lake):
    healthy(lake)
    assert [r for r in run_checks(lake.platform, NOW) if r.status != "pass"] == []
    missed = []
    for name, sql in DAMAGE.items():
        lake.rows("BEGIN TRANSACTION")
        lake.rows(sql)
        (result,) = run_checks(lake.platform, NOW, only=name)
        lake.rows("ROLLBACK")
        if result.status != "fail":
            missed.append(name)
    assert missed == []


def failing(lake, severity="gate"):
    return {r.name for r in run_checks(lake.platform, NOW) if r.status == "fail" and r.severity == severity}


def test_a_product_that_was_never_captured_does_not_stop_the_answers(lake):
    healthy(lake)
    lake.rows("DELETE FROM ops.source_totals")
    lake.add(("orders", "I", T, order(90)), ("order_items", "I", T, item(90, 90, product_id=77)))
    assert failing(lake) == set()
    assert failing(lake, "warn") >= {"items_to_products"}


def test_a_line_whose_order_is_explained_does_not_stop_the_answers(lake):
    """Line 1 moved to order 3 in a change that was rejected, then order 1 was deleted."""
    healthy(lake)
    lake.rows("DELETE FROM ops.source_totals")
    lake.add(("order_items", "U", T, item(1, 3, quantity=0)), ("orders", "D", T, order(1)))
    lake.rows("UPDATE ops.batches SET totals_consistent = TRUE")
    assert "items_to_orders" not in failing(lake)


def test_a_line_may_land_before_its_order_while_transactions_are_open(lake):
    healthy(lake)
    lake.rows("DELETE FROM ops.source_totals")
    lake.add(("order_items", "I", T, item(90, 90)))  # `land` marks the totals as not consistent
    assert "items_to_orders" not in failing(lake)
    lake.rows("UPDATE ops.batches SET totals_consistent = TRUE")
    assert "items_to_orders" in failing(lake)


def test_old_events_that_arrive_again_do_not_hide_a_broken_partner(lake):
    """The last 100 events come with every batch, and here they are still good."""
    healthy(lake)
    old = [("returns", "U", T, returned(i, i), i) for i in range(1001, 1101)]
    lake.add(*old)
    assert "no_table_mostly_rejected" not in failing(lake, "alert")
    broken = [("returns", "U", T, returned(i, i, quantity=None), i) for i in range(1101, 1121)]
    batch = lake.land(*old, *broken)
    for _ in range(2):  # a replay finds the rejects already there, and must not forget the alert
        lake.load(batch)
        assert "no_table_mostly_rejected" in failing(lake, "alert")


@pytest.mark.parametrize("hours, expected", [(25, "pass"), (27, "fail")])
def test_freshness_depends_on_the_clock(lake, hours, expected):
    healthy(lake)
    results = run_checks(lake.platform, datetime(2026, 1, 1) + timedelta(hours=hours))
    assert {r.status for r in results if r.name.endswith("26_hours")} == {expected}


def test_reconciliation_is_skipped_when_the_source_was_mid_transaction(lake):
    healthy(lake)
    lake.rows("UPDATE ops.batches SET totals_consistent = FALSE")
    results = run_checks(lake.platform, NOW)
    assert {r.status for r in results if r.group == "reconciliation"} == {"skip"}
