"""A data test that cannot fail is worthless, so each group is shown to catch real damage."""

from datetime import datetime, timedelta

import pytest

from medallion.checks import definitions, run_checks

from .conftest import customer, item, order, product, returned

NOW = datetime(2026, 1, 1, 1)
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
    "items_to_products": "UPDATE silver.products SET is_deleted = TRUE",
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
    lake.add(*changes, fx={"2025-01-01": {"INR": 100.0, "USD": 1.25}})
    metrics = [("rows_customers", 1), ("rows_products", 1), ("rows_orders", 48), ("rows_order_items", 48)]
    metrics.append(("key_hash_order_items", sum(i * i for i in range(1, 49))))
    lake.rows("DELETE FROM ops.source_totals")
    for metric, value in metrics:
        lake.rows(f"INSERT INTO ops.source_totals VALUES ('b000001', '{metric}', 'all', {value})")
    for day, value in totals.items():
        lake.rows(f"INSERT INTO ops.source_totals VALUES ('b000001', 'daily_amount', '{day}', {value})")
    lake.rows("UPDATE ops.batches SET totals_consistent = TRUE")


def test_there_are_forty_and_each_has_a_damage_case():
    names = [c["name"] for c in definitions()]
    assert len(names) == 40 and set(names) == set(DAMAGE)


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
