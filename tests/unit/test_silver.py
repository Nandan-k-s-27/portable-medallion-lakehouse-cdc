from dataclasses import replace

import pytest

from .conftest import customer, item, order, product, returned

T0 = "2025-04-01 00:00:00"
BAD_ROWS = [
    ("orders", order(order_id=None), "R01_order_id_missing"),
    ("orders", order(customer_id=None), "R02_customer_id_missing"),
    ("orders", order(order_ts=None), "R03_order_ts_invalid"),
    ("orders", order(order_ts="yesterday"), "R03_order_ts_invalid"),
    ("orders", order(order_ts="2026-09-01T00:00:00+00:00"), "R03_order_ts_invalid"),
    ("orders", order(status=None), "R04_status_unknown"),
    ("orders", order(currency="XXX"), "R05_currency_unknown"),
    # NULL NOT IN (...) is neither true nor false; this is the row that slips through naive SQL
    ("orders", order(currency=None), "R05_currency_unknown"),
    ("orders", order(amount=-1), "R06_amount_invalid"),
    ("orders", order(amount="ten"), "R06_amount_invalid"),
    ("orders", {k: v for k, v in order().items() if k != "amount"}, "R06_amount_invalid"),
    ("orders", order(currency=None, amount=None), "R05_currency_unknown,R06_amount_invalid"),
    ("customers", customer(segment="VIP"), "R04_segment_unknown"),
    ("products", product(sku=None), "R02_sku_missing"),
    ("order_items", item(quantity=0), "R04_quantity_invalid"),
    ("returns", returned(quantity=None), "R03_quantity_missing"),
    ("returns", returned(quantity="1 pcs"), "R04_quantity_invalid"),
    ("returns", returned(quantity={"value": 1}), "R04_quantity_invalid"),
    # present but unusable: without its own check such a value is stored as NULL and nobody hears of it
    ("returns", returned(return_id="RET-1"), "R01_return_id_missing"),
    ("returns", returned(return_id="RET-2"), "R01_return_id_missing"),
    ("returns", returned(order_item_id="OI-1"), "R02_order_item_id_missing"),
    ("returns", returned(order_item_id=10.5), "R02_order_item_id_missing"),
    ("returns", returned(quantity=1.5), "R04_quantity_invalid"),
    ("returns", returned(quantity=99999999999), "R04_quantity_invalid"),
    ("products", product(sku="  "), "R02_sku_missing"),
    ("customers", customer(city=""), "R03_city_missing"),
    ("customers", customer(-1), "R05_customer_id_invalid"),
    ("products", product(-1), "R04_product_id_invalid"),
    ("orders", order(order_ts="1899-12-30T00:00:00+00:00"), "R07_order_ts_too_old"),
]


def test_each_bad_row_is_quarantined_with_the_rule_that_caught_it(lake):
    # sequence_no follows the list, so each rule id is matched to the row that should trigger it
    result = lake.add(*[(table, "I", T0, payload) for table, payload, _ in BAD_ROWS])
    assert result["landed"] == result["rejected"] == len(BAD_ROWS)
    found = lake.rows("SELECT source_table, failed_rules FROM quarantine.rejected_rows ORDER BY sequence_no")
    assert found == [(table, rules) for table, _, rules in BAD_ROWS]
    for table in ("orders", "customer_changes", "products", "order_items", "returns"):
        assert lake.rows(f"SELECT COUNT(*) FROM silver.{table}") == [(0,)]


def test_one_bad_row_does_not_stop_the_good_ones(lake):
    lake.add(("orders", "I", T0, order(1)), ("orders", "I", T0, order(2, amount=-5)), ("orders", "I", T0, order(3)))
    assert lake.rows("SELECT order_id FROM silver.orders ORDER BY 1") == [(1,), (3,)]


def test_a_delete_is_never_rejected_for_its_old_values(lake):
    lake.add(("orders", "I", T0, order(1)))
    lake.add(("orders", "D", T0, order(1, amount=-5, currency=None)))
    assert lake.rows("SELECT is_deleted FROM silver.orders") == [(True,)]
    assert lake.rejects() == []


def test_timestamps_become_utc(lake):
    lake.add(("orders", "I", T0, order(1, ts="2025-03-10T02:00:00+05:30")))
    assert lake.rows("SELECT CAST(order_ts AS VARCHAR) FROM silver.orders")[0][0].startswith("2025-03-09 20:30:00")


def test_a_timestamp_without_a_zone_is_utc_on_every_machine(lake):
    lake.add(("orders", "I", T0, order(1, ts="2025-03-10T02:00:00")))
    assert lake.rows("SELECT CAST(order_ts AS VARCHAR) FROM silver.orders")[0][0].startswith("2025-03-10 02:00:00")


def test_duplicates_in_a_file_and_across_batches_collapse(lake):
    change = ("orders", "U", T0, order(1), 500)
    lake.add(change, change)
    lake.add(change)
    assert lake.rows("SELECT COUNT(*) FROM silver.orders") == [(1,)]
    lake.add(("customers", "U", T0, customer(1), 501), ("customers", "U", T0, customer(1), 501))
    assert lake.rows("SELECT COUNT(*) FROM silver.customer_changes") == [(1,)]


def test_an_older_change_never_overwrites_a_newer_one(lake):
    lake.add(("orders", "U", T0, order(1, status="cancelled"), 20))
    lake.add(("orders", "U", T0, order(1, status="placed"), 10))
    assert lake.rows("SELECT status, sequence_no FROM silver.orders") == [("cancelled", 20)]


def test_a_late_insert_does_not_bring_back_a_deleted_row(lake):
    lake.add(("orders", "D", T0, order(1), 20))
    lake.add(("orders", "I", T0, order(1), 10))
    assert lake.rows("SELECT is_deleted FROM silver.orders") == [(True,)]


def test_a_correction_closes_the_quarantined_row(lake):
    lake.add(("orders", "I", T0, order(1, amount=-5)))
    assert lake.rejects(only_open=True) == [("orders", "R06_amount_invalid")]
    lake.add(("orders", "U", T0, order(1, amount=5)))
    assert lake.rejects(only_open=True) == []
    assert lake.rejects() == [("orders", "R06_amount_invalid")]  # kept as a record


def test_the_same_bad_event_in_several_batches_is_one_reject(lake):
    """The extractor reads the partner's last events again in every batch."""
    bad = ("returns", "U", T0, returned(1, quantity=None), 7)
    assert lake.add(bad)["new_rejects"] == 1
    assert lake.add(bad)["new_rejects"] == 0
    assert lake.rejects() == [("returns", "R03_quantity_missing")]
    assert lake.add(("returns", "U", T0, returned(1, quantity=0), 7))["new_rejects"] == 1  # the event changed


def test_a_renamed_key_is_closed_by_its_alias(lake):
    renamed = returned(1)
    renamed["rid"] = renamed.pop("return_id")
    batch = lake.land(("returns", "U", T0, renamed, 7))
    lake.load(batch)
    assert lake.rejects(only_open=True) == [("returns", "R01_return_id_missing")]
    returns = lake.contracts["returns"]
    column = replace(returns.columns["return_id"], aliases=("rid",))
    fixed = {**lake.contracts, "returns": replace(returns, columns={**returns.columns, "return_id": column})}
    lake.load(batch, contracts=fixed)
    assert lake.rejects(only_open=True) == []
    assert lake.rows("SELECT return_id FROM silver.returns") == [(1,)]


def test_a_rejected_delete_is_not_a_living_row(lake):
    lake.add(("customers", "I", T0, customer(-5)))
    assert lake.rows("SELECT COUNT(*) FROM ops.current_customers") == [(1,)]
    lake.add(("customers", "D", T0, customer(-5)))
    assert lake.rows("SELECT COUNT(*) FROM ops.current_customers") == [(0,)]


@pytest.mark.parametrize("inr, usd", [(100000.0, 0.0001), (0.0001, 100000.0)])
def test_every_accepted_exchange_rate_can_be_used(lake, inr, usd):
    lake.add(fx={"2025-03-07": {"INR": inr, "USD": usd}})
    assert lake.rejects() == []
    assert lake.rows("SELECT COUNT(*) FROM gold.fx_daily WHERE to_inr IS NULL OR to_usd IS NULL") == [(0,)]


def test_an_exchange_rate_that_cannot_be_true_is_rejected(lake):
    lake.add(fx={"2025-04-01": {"INR": 1e300, "USD": 1.1}})
    assert lake.rejects() == [("fx_rates", "R04_rate_absurd")]


def test_a_table_that_is_mostly_rejected_is_reported_however_large_the_batch(lake, caplog):
    bad = [("returns", "U", T0, returned(i, quantity=None)) for i in range(1, 4)]
    lake.add(*[("orders", "I", T0, order(i)) for i in range(1, 400)], *bad)
    assert "returns: 3 of 3 rows quarantined" in caplog.text and "orders" not in caplog.text


def test_replaying_a_batch_does_not_duplicate_or_reopen_rejects(lake):
    first = lake.land(("orders", "I", T0, order(1, amount=-5)), ("orders", "I", T0, order(2, amount=-5)))
    lake.load(first)
    lake.add(("orders", "U", T0, order(1, amount=5)))
    before = lake.rows("SELECT * FROM quarantine.rejected_rows ORDER BY reject_id")
    lake.load(first)
    assert lake.rows("SELECT * FROM quarantine.rejected_rows ORDER BY reject_id") == before


def test_a_renamed_column_is_recovered_from_bronze_by_adding_an_alias(lake):
    renamed = returned(1)
    renamed["qty"] = renamed.pop("quantity")
    batch = lake.land(("returns", "U", T0, renamed), ("orders", "I", T0, order(1)))
    lake.load(batch)
    assert lake.rejects(only_open=True) == [("returns", "R03_quantity_missing")]
    assert lake.rows("SELECT COUNT(*) FROM silver.orders") == [(1,)]  # other tables still load

    contract = lake.contracts["returns"]
    quantity = replace(contract.columns["quantity"], aliases=("qty",))
    fixed = {
        **lake.contracts,
        "returns": replace(contract, columns={**contract.columns, "quantity": quantity}),
    }
    lake.load(batch, contracts=fixed)
    assert lake.rejects(only_open=True) == []
    assert lake.rows("SELECT return_id, quantity FROM silver.returns") == [(1, 1)]


@pytest.mark.parametrize("damage", ["truncate", "edit"])
def test_a_damaged_file_is_refused_and_nothing_is_loaded(lake, damage):
    batch = lake.land(("orders", "I", T0, order(1)))
    path = next((lake.folder / "landing").rglob("*.parquet"))
    data = path.read_bytes()
    path.write_bytes(data[:-20] if damage == "truncate" else data[:50] + b"!" + data[51:])
    with pytest.raises(ValueError, match="checksum"):
        lake.load(batch)
    assert lake.rows("SELECT COUNT(*) FROM bronze.orders_raw") == [(0,)]
    assert lake.rows("SELECT status FROM ops.run_log") == [("failed",)]


def test_a_failure_halfway_leaves_no_trace_and_the_retry_works(lake, monkeypatch):
    batch = lake.land(("orders", "I", T0, order(1)), ("order_items", "I", T0, item(1)))
    real, calls = lake.platform.load_file, []

    def fail_on_second_table(table, *args):
        calls.append(table)
        if table == "order_items":
            raise OSError("connection lost")
        real(table, *args)

    monkeypatch.setattr(lake.platform, "load_file", fail_on_second_table)
    with pytest.raises(OSError):
        lake.load(batch)
    assert calls == ["orders", "order_items"]
    assert lake.rows("SELECT COUNT(*) FROM bronze.orders_raw") == [(0,)]
    assert lake.rows("SELECT COUNT(*) FROM silver.orders") == [(0,)]
    monkeypatch.undo()
    lake.load(batch)
    assert lake.rows("SELECT COUNT(*) FROM silver.orders") == [(1,)]
