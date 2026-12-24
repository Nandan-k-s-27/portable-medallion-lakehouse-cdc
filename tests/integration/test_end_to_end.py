import json
import uuid
from dataclasses import replace

import httpx
import psycopg
import pytest

from medallion import extractor
from medallion.checks import run_checks
from medallion.config import ROOT, env, extractor_dsn, optional, pg_dsn
from medallion.contracts import load_contracts
from medallion.landing import S3Landing
from medallion.pipeline import pending

pytestmark = pytest.mark.integration

CUSTOMER = "INSERT INTO shop.customers VALUES (%s, 'A', 'a@example.com', '0', 'Pune', 'Consumer', now(), now())"


def change_ids(stack) -> list[int]:
    return [r[0] for r in stack.rows("SELECT sequence_no FROM bronze.customers_raw ORDER BY 1")]


def test_a_transaction_that_commits_late_is_not_lost(stack):
    slow = psycopg.connect(stack.dsn)
    slow.execute(CUSTOMER, (1,))  # takes change_id 1 and stays open
    with psycopg.connect(stack.dsn) as fast:
        fast.execute(CUSTOMER, (2,))  # takes change_id 2 and commits first

    first = stack.extract()
    stack.load(first["batch_id"])
    seen_by_naive_reader = stack.source("SELECT max(change_id) FROM cdc.change_log")[0][0]
    assert seen_by_naive_reader == 2  # "id above the last one" would now resume after 2
    assert change_ids(stack) == []  # ours waits for the open transaction
    assert first["source_totals"]["consistent"] is False

    slow.commit()
    slow.close()
    missed = stack.source(f"SELECT change_id FROM cdc.change_log WHERE change_id <= {seen_by_naive_reader} ORDER BY 1")
    assert missed == [(1,), (2,)]  # change 1 is now visible, below the naive reader's watermark

    second = stack.extract()
    stack.load(second["batch_id"])
    assert change_ids(stack) == [1, 2]
    assert second["source_totals"]["consistent"] is True


@pytest.mark.parametrize("dies_at_write", [1, 3, 7])
def test_an_extractor_killed_at_any_write_leaves_no_gap_and_no_duplicate(stack, monkeypatch, dies_at_write):
    stack.simulate(12, seed_first=True)
    real, writes = stack.landing.put, []

    def dying_put(key, data):
        writes.append(key)
        if len(writes) == dies_at_write:
            raise KeyboardInterrupt  # not an Exception, so nothing in the extractor can swallow it
        real(key, data)

    monkeypatch.setattr(stack.landing, "put", dying_put)
    with pytest.raises(KeyboardInterrupt):
        stack.extract()
    assert stack.landing.batches() == []  # files may exist, a batch does not
    monkeypatch.setattr(stack.landing, "put", real)

    manifest = stack.extract()
    named = {f["path"] for f in manifest["files"]} | {"batches/b000001/manifest.json"}
    assert set(stack.landing.keys("batches/")) == named
    stack.load(manifest["batch_id"])
    assert stack.extract()["sources"]["shop"]["rows"] == 0
    for table in ("customers", "products", "orders", "order_items"):
        loaded = stack.rows(f"SELECT COUNT(*), COUNT(DISTINCT sequence_no) FROM bronze.{table}_raw")
        logged = stack.source(f"SELECT count(*) FROM cdc.change_log WHERE table_name = '{table}'")[0][0]
        assert loaded == [(logged, logged)]


def test_three_batches_reconcile_with_postgres_and_replay_cleanly(stack):
    stack.simulate(35, seed_first=True)
    batches = []
    for days in (0, 3, 3):
        stack.simulate(days)
        batches.append(stack.extract()["batch_id"])
        stack.load(batches[-1])
        assert [(r.name, r.offending) for r in run_checks(stack.platform) if r.status != "pass"] == []

    # straight against the source, without going through the manifest
    rejected = "SELECT order_id FROM ops.current_orders EXCEPT SELECT order_id FROM silver.orders WHERE NOT is_deleted"
    waiting = {r[0] for r in stack.rows(rejected)}
    source = {r[0]: r[1] for r in stack.source("SELECT order_id, amount FROM shop.orders")}
    silver = dict(stack.rows("SELECT order_id, amount FROM silver.orders WHERE NOT is_deleted"))
    assert waiting and set(silver) | waiting == set(source)
    assert all(source[k] == v for k, v in silver.items())

    before = stack.gold()
    stack.load(batches[0])
    assert stack.gold() == before


def test_a_renamed_partner_column_goes_to_quarantine_and_is_recovered(stack):
    stack.simulate(20, seed_first=True)
    stack.partner.state["drift"] = "rename_column"
    manifest = stack.extract()
    assert manifest["drift"] == [{"table": "returns", "unexpected": ["qty"], "missing": ["quantity"]}]
    stack.load(manifest["batch_id"])
    landed = manifest["sources"]["partner"]["rows"]
    count = "SELECT COUNT(*) FROM quarantine.rejected_rows WHERE resolved_at IS NULL AND source_table = 'returns'"
    assert landed > 0 and stack.rows(f"{count} AND failed_rules = 'R03_quantity_missing'") == [(landed,)]
    assert stack.rows("SELECT COUNT(*) FROM gold.fact_sales")[0][0] > 0

    contracts = load_contracts()
    returns = contracts["returns"]
    quantity = replace(returns.columns["quantity"], aliases=("qty",))
    contracts["returns"] = replace(returns, columns={**returns.columns, "quantity": quantity})
    stack.load(manifest["batch_id"], contracts=contracts)
    assert stack.rows(count) == [(0,)]
    assert stack.rows("SELECT COUNT(*) FROM silver.returns") == [(landed,)]
    assert stack.rows("SELECT COUNT(*) FROM gold.fact_sales WHERE returned_quantity > 0")[0][0] > 0


@pytest.mark.parametrize("mode, rejected", [("add_column", False), ("type_change", True)])
def test_other_partner_drift(stack, mode, rejected):
    stack.simulate(20, seed_first=True)
    stack.partner.state["drift"] = mode
    manifest = stack.extract()
    stack.load(manifest["batch_id"])
    landed = manifest["sources"]["partner"]["rows"]
    kept = stack.rows("SELECT COUNT(*) FROM silver.returns")[0][0]
    assert landed > 0 and kept == (0 if rejected else landed)
    if mode == "add_column":
        assert manifest["drift"][0]["unexpected"] == ["warehouse_code"]


def test_a_partner_outage_does_not_stop_the_shop_and_catches_up_later(stack, monkeypatch):
    stack.simulate(20, seed_first=True)
    monkeypatch.setattr(extractor.time, "sleep", lambda _: None)
    real = extractor._get_json

    def down(client, url, params):
        raise httpx.ConnectError("partner is down")

    monkeypatch.setattr(extractor, "_get_json", down)
    manifest = stack.extract()
    assert manifest["sources"]["partner"]["status"] == "failed"
    assert manifest["sources"]["shop"]["status"] == "ok"
    stack.load(manifest["batch_id"])
    failing = {r.name for r in run_checks(stack.platform) if r.status == "fail"}
    assert failing == {"partner_extracted_within_26_hours"}

    monkeypatch.setattr(extractor, "_get_json", real)
    recovered = stack.extract()
    assert recovered["sources"]["partner"]["rows"] == stack.source("SELECT count(*) FROM partner.returns")[0][0]


def test_a_source_restored_to_an_earlier_moment_is_refused(stack):
    """The restored database hands out change ids again. Silver would take the new changes for old ones."""
    with psycopg.connect(stack.dsn) as source:
        source.execute(CUSTOMER, (1,))
        source.commit()
        source.execute(CUSTOMER, (2,))
    stack.extract()
    with psycopg.connect(stack.dsn) as source:  # what a restore to just before customer 2 leaves behind
        source.execute("DELETE FROM cdc.change_log WHERE change_id = 2")
        source.execute("ALTER TABLE cdc.change_log ALTER COLUMN change_id RESTART WITH 2")
    with pytest.raises(extractor.SourceReplaced, match="change 2"):
        stack.extract()
    with psycopg.connect(stack.dsn) as source:
        source.execute(CUSTOMER, (3,))  # takes change id 2 again, with other content
    with pytest.raises(extractor.SourceReplaced, match="change 2"):
        stack.extract()
    assert stack.landing.batches() == ["b000001"]


def test_a_source_whose_transactions_start_again_is_refused(stack):
    manifest = stack.extract()
    manifest["next"]["low_tx"] = str(2**60)
    stack.landing.put("batches/b000001/manifest.json", json.dumps(manifest).encode())
    with pytest.raises(extractor.SourceReplaced, match="only at"):
        stack.extract()


def test_a_trimmed_change_log_is_not_mistaken_for_a_restored_one(stack):
    with psycopg.connect(stack.dsn) as source:
        source.execute(CUSTOMER, (1,))
    stack.extract()
    with psycopg.connect(stack.dsn) as source:
        source.execute("DELETE FROM cdc.change_log")
        source.execute(CUSTOMER, (2,))
    assert stack.extract()["sources"]["shop"]["rows"] == 1


def test_an_open_transaction_that_holds_changes_back_is_reported(stack):
    with psycopg.connect(stack.dsn) as slow, psycopg.connect(stack.dsn, autocommit=True) as fast:
        slow.execute(CUSTOMER, (1,))
        fast.execute(CUSTOMER, (2,))
        first, second = stack.extract(), stack.extract()
        assert first["held_since"] is None and second["held_since"] == first["extracted_at"]
        assert second["source_totals"]["metrics"][-1][0] == "held_back_hours"
        slow.rollback()
    assert stack.extract()["held_since"] is None


def test_odd_dates_and_amounts_do_not_stop_the_extraction(stack):
    order = "INSERT INTO shop.orders VALUES (%s, 1, %s, 'placed', 'INR', %s, now())"
    with psycopg.connect(stack.dsn) as source:
        for number, moment in enumerate(["infinity", "20255-01-01", "0044-03-15 BC", "2025-06-01"], 1):
            source.execute(order, (number, moment, 5))
        source.execute(order, (5, "2025-06-01", "NaN"))
    manifest = stack.extract()
    assert ["daily_amount", "2025-06-01", "5.00"] in manifest["source_totals"]["metrics"]
    assert stack.load(manifest["batch_id"])["tables"]["orders"][0] == 5
    assert [r.name for r in run_checks(stack.platform) if r.group == "reconciliation" and r.status != "pass"] == []


def test_only_one_extractor_runs_at_a_time(stack):
    with psycopg.connect(stack.dsn, autocommit=True) as other:
        other.execute("SELECT pg_advisory_lock(%s)", (extractor.LOCK_ID,))
        with pytest.raises(extractor.AlreadyRunning):
            stack.extract()
    assert stack.extract()["batch_id"] == "b000001"


def test_the_change_log_orders_two_updates_in_one_transaction(stack):
    with psycopg.connect(stack.dsn) as connection:
        connection.execute(CUSTOMER, (1,))
        connection.execute("UPDATE shop.customers SET city = 'Delhi'")
        connection.execute("UPDATE shop.customers SET city = 'Mumbai'")
    times = [r[0] for r in stack.source("SELECT changed_at FROM cdc.change_log ORDER BY change_id")]
    assert len(times) == 3 and times == sorted(set(times))


def test_the_same_batch_travels_through_the_s3_landing_zone(stack):
    stack.simulate(12, seed_first=True)
    bucket = f"test-{uuid.uuid4().hex[:12]}"
    stack.landing = S3Landing(bucket, create=True)
    try:
        manifest = stack.extract()
        assert pending(stack.platform, stack.landing) == ["b000001"]
        result = stack.load("b000001")
        assert result["landed"] == sum(f["rows"] for f in manifest["files"]) > 0
        assert pending(stack.platform, stack.landing) == []
    finally:
        for key in stack.landing.keys(""):
            stack.landing.delete(key)
        stack.landing.s3.delete_bucket(Bucket=bucket)


def test_rows_older_than_the_change_log_can_be_backfilled(stack):
    order = "INSERT INTO shop.orders VALUES (%s, 1, '2025-06-02', 'placed', 'INR', 5, now())"
    with psycopg.connect(stack.dsn) as source:
        source.execute("ALTER TABLE shop.customers DISABLE TRIGGER USER")
        source.execute("ALTER TABLE shop.orders DISABLE TRIGGER USER")
        source.execute(CUSTOMER, (1,))
        source.execute(order, (1,))
        source.execute("ALTER TABLE shop.customers ENABLE TRIGGER USER")
        source.execute("ALTER TABLE shop.orders ENABLE TRIGGER USER")
        source.execute(order, (2,))
    script = (ROOT / "source/backfill_existing_rows.sql").read_text(encoding="utf-8")
    with psycopg.connect(stack.dsn, autocommit=True) as source:
        source.execute(script)
        source.execute(script)
    manifest = stack.extract()
    assert manifest["sources"]["shop"]["rows"] == 3
    stack.load(manifest["batch_id"])
    assert [r.name for r in run_checks(stack.platform) if r.group == "reconciliation" and r.status != "pass"] == []


def test_the_extractor_role_reads_the_shop_and_writes_nothing(monkeypatch):
    if not optional("EXTRACTOR_DB_USER"):
        pytest.skip("EXTRACTOR_DB_USER is not set in .env")
    with psycopg.connect(extractor_dsn(), autocommit=True) as connection:
        for table in ("shop.customers", "shop.order_items", "cdc.change_log"):
            connection.execute(f"SELECT count(*) FROM {table}")
        for statement in (
            "DELETE FROM shop.orders",
            "INSERT INTO cdc.change_log (table_name, op, row_data, changed_at) VALUES ('orders', 'I', '{}', now())",
            "SELECT * FROM partner.returns",
        ):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                connection.execute(statement)


def test_the_partner_role_cannot_read_the_shop():
    with psycopg.connect(pg_dsn(), user="partner_api", password=env("PARTNER_DB_PASSWORD")) as connection:
        connection.execute("SELECT count(*) FROM partner.returns")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("SELECT * FROM shop.customers")
