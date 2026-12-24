"""What must hold when the landing zone, the lakehouse and the contracts stop agreeing with each other:
nothing is dropped before it can be replaced, and nothing is skipped without a word."""

import shutil
from dataclasses import replace

import pytest

from medallion import pipeline
from medallion.checks import run_checks
from medallion.contracts import Column, Rule

from .conftest import customer, item, order, product, returned

T0 = "2025-04-01 00:00:00"


@pytest.fixture
def loaded(lake):
    """Three loaded batches: a sale, a second sale, a return."""
    if lake.platform.name != "duckdb":
        pytest.skip("shared Python, and it would leave the shared emulator in pieces")
    base = [("products", "I", T0, product(1)), ("customers", "I", T0, customer(1))]
    lake.add(*base, ("orders", "I", T0, order(1)), ("order_items", "I", T0, item(1)))
    lake.add(("orders", "I", T0, order(2)), ("order_items", "I", T0, item(2, 2)))
    lake.add(("returns", "U", T0, returned(1)))
    return lake


def forget_cache(lake) -> None:
    shutil.rmtree(lake.folder / "cache", ignore_errors=True)


def rebuild(lake, contracts=None):
    return pipeline.rebuild(lake.platform, lake.landing, contracts=contracts, cache=lake.folder / "cache")


def test_a_landing_zone_that_started_over_is_not_taken_for_the_old_one(loaded):
    before = loaded.gold()
    shutil.rmtree(loaded.folder / "landing")
    for number in (1, 2, 3):
        change = ("orders", "I", T0, order(10 + number))
        loaded.land(change, number=number, extracted_at="2026-02-01 00:00:00")
    with pytest.raises(pipeline.LandingReplaced, match="--rebuild"):
        pipeline.pending(loaded.platform, loaded.landing)
    with pytest.raises(pipeline.LandingReplaced):
        loaded.load("b000002")
    assert loaded.gold() == before


def test_a_loaded_batch_that_left_the_landing_zone_is_noticed(loaded):
    loaded.landing.delete("batches/b000002/manifest.json")
    with pytest.raises(pipeline.LandingReplaced, match="b000002"):
        pipeline.pending(loaded.platform, loaded.landing)


def test_new_batches_are_pending_and_loaded_ones_are_not(loaded):
    assert pipeline.pending(loaded.platform, loaded.landing) == []
    batch = loaded.land(("orders", "I", T0, order(3)), extracted_at="2026-01-02 00:00:00.123456")
    assert pipeline.pending(loaded.platform, loaded.landing) == [batch]
    loaded.load(batch)
    assert pipeline.pending(loaded.platform, loaded.landing) == []


def empty_zone(lake):
    shutil.rmtree(lake.folder / "landing")


def damaged_last_file(lake):
    path = next((lake.folder / "landing/batches/b000003").rglob("part-*"))
    path.write_bytes(path.read_bytes() + b"!")


def missing_batch(lake):
    lake.landing.delete("batches/b000002/manifest.json")


@pytest.mark.parametrize("damage", [empty_zone, damaged_last_file, missing_batch])
def test_a_rebuild_that_cannot_succeed_drops_nothing(loaded, damage):
    before = loaded.gold()
    damage(loaded)
    forget_cache(loaded)
    with pytest.raises(ValueError):
        rebuild(loaded)
    assert loaded.gold() == before
    assert loaded.rows("SELECT COUNT(*) FROM bronze.orders_raw") == [(2,)]


@pytest.mark.parametrize("transactional", [True, False])
@pytest.mark.parametrize("drops_before_the_kill", [0, 1, 2, 9, 20])
def test_a_rebuild_killed_while_dropping_is_repaired_by_the_next_load(
    loaded, monkeypatch, drops_before_the_kill, transactional
):
    """Snowflake commits every DROP by itself, so the order of the drops has to be safe as well."""
    before, real, drops = loaded.gold(), loaded.platform.execute, []
    monkeypatch.setattr(loaded.platform, "transactional_ddl", transactional)

    def dying(sql):
        if sql.startswith("DROP TABLE"):
            if len(drops) == drops_before_the_kill:
                raise KeyboardInterrupt
            drops.append(sql)
        return real(sql)

    monkeypatch.setattr(loaded.platform, "execute", dying)
    with pytest.raises(KeyboardInterrupt):
        rebuild(loaded)
    monkeypatch.setattr(loaded.platform, "execute", real)
    if drops_before_the_kill and not transactional:  # half of the old tables are left: only a rebuild may go on
        with pytest.raises(pipeline.LayoutChanged, match="--rebuild"):
            pipeline.init(loaded.platform)
        rebuild(loaded)
    pipeline.init(loaded.platform)
    for batch in pipeline.pending(loaded.platform, loaded.landing):
        loaded.load(batch)
    assert loaded.gold() == before


def strict(contracts):
    """Order 2 becomes unacceptable."""
    orders = contracts["orders"]
    return {**contracts, "orders": replace(orders, rules=(*orders.rules, Rule("R09_small", "order_id", "max", 1)))}


@pytest.mark.parametrize("dies_at", ["DROP TABLE silver.orders", "DROP TABLE bronze", "INSERT INTO ops.batches"])
def test_a_killed_rebuild_never_mixes_old_and_new_rules(loaded, monkeypatch, dies_at):
    real, contracts = loaded.platform.execute, strict(loaded.contracts)
    monkeypatch.setattr(loaded.platform, "transactional_ddl", False)

    def dying(sql):
        if sql.startswith(dies_at):
            raise KeyboardInterrupt
        return real(sql)

    monkeypatch.setattr(loaded.platform, "execute", dying)
    with pytest.raises(KeyboardInterrupt):
        rebuild(loaded, contracts)
    monkeypatch.setattr(loaded.platform, "execute", real)
    try:
        pipeline.init(loaded.platform, contracts)
    except pipeline.LayoutChanged:
        rebuild(loaded, contracts)
    for batch in pipeline.pending(loaded.platform, loaded.landing):
        loaded.load(batch, contracts=contracts)
    assert loaded.rows("SELECT order_id FROM silver.orders") == [(1,)]


def test_half_a_rebuild_does_not_pass_for_the_whole(loaded, monkeypatch):
    def unfinished():
        return run_checks(loaded.platform, only="rebuild_finished")[0].status

    assert unfinished() == "pass"
    real = pipeline.load

    def dying(platform, landing, batch, *rest):
        if batch == "b000003":
            raise KeyboardInterrupt
        return real(platform, landing, batch, *rest)

    monkeypatch.setattr(pipeline, "load", dying)
    with pytest.raises(KeyboardInterrupt):
        rebuild(loaded)
    assert unfinished() == "fail"
    monkeypatch.setattr(pipeline, "load", real)
    loaded.load("b000003")
    assert unfinished() == "pass"


def test_a_rewound_landing_zone_is_accepted_once_it_was_extracted_again(loaded):
    """What the runbook says to do about a damaged file without a backup."""
    for number in (2, 3):
        loaded.landing.delete(f"batches/b00000{number}/manifest.json")
    before = loaded.gold()
    with pytest.raises(pipeline.LandingReplaced, match="medallion extract"):
        rebuild(loaded)
    assert loaded.gold() == before
    again = [
        ("orders", "I", T0, order(2), 5),
        ("order_items", "I", T0, item(2, 2), 6),
        ("returns", "U", T0, returned(1), 7),
    ]
    loaded.land(*again, number=2, extracted_at="2026-02-01 00:00:00")
    with pytest.raises(pipeline.LandingReplaced):
        pipeline.pending(loaded.platform, loaded.landing)
    assert rebuild(loaded) == 2
    assert pipeline.pending(loaded.platform, loaded.landing) == []
    assert len(loaded.gold()["fact_sales"]) == 2


def test_a_gap_before_a_new_batch_is_noticed(loaded):
    loaded.land(("orders", "I", T0, order(3)))
    loaded.land(("orders", "I", T0, order(4)))
    loaded.landing.delete("batches/b000004/manifest.json")
    with pytest.raises(pipeline.LandingReplaced, match="b000004"):
        pipeline.pending(loaded.platform, loaded.landing)


def test_a_rebuild_leaves_tables_that_are_not_ours(loaded):
    loaded.rows("CREATE TABLE gold.my_targets AS SELECT 7 AS target")
    rebuild(loaded)
    assert loaded.rows("SELECT target FROM gold.my_targets") == [(7,)]


def test_the_order_of_columns_in_a_contract_does_not_matter(loaded):
    orders = loaded.contracts["orders"]
    turned = replace(orders, columns=dict(reversed(orders.columns.items())))
    pipeline.init(loaded.platform, {**loaded.contracts, "orders": turned})


def with_column(contracts, reconcile=False):
    orders = contracts["orders"]
    columns = {**orders.columns, "channel": Column("channel", "varchar")}
    extra = ("channel",) if reconcile else ()
    return {**contracts, "orders": replace(orders, columns=columns, reconcile=(*orders.reconcile, *extra))}


@pytest.mark.parametrize("reconcile", [False, True])
def test_a_new_column_asks_for_a_rebuild_and_the_rebuild_works(loaded, reconcile):
    changed = with_column(loaded.contracts, reconcile)
    with pytest.raises(pipeline.LayoutChanged, match="--rebuild"):
        pipeline.init(loaded.platform, changed)
    before = loaded.gold()
    rebuild(loaded, changed)
    assert loaded.gold() == before
    assert loaded.rows("SELECT channel FROM silver.orders") == [(None,), (None,)]
    pipeline.init(loaded.platform, changed)


def test_a_changed_type_asks_for_a_rebuild_but_an_alias_or_a_rule_does_not(loaded):
    returns = loaded.contracts["returns"]
    for column, asks in [(Column("quantity", "decimal(18,2)"), True), (Column("quantity", "integer", ("qty",)), False)]:
        changed = {**loaded.contracts, "returns": replace(returns, columns={**returns.columns, "quantity": column})}
        if asks:
            with pytest.raises(pipeline.LayoutChanged):
                pipeline.init(loaded.platform, changed)
        else:
            pipeline.init(loaded.platform, changed)
    pipeline.init(loaded.platform, {**loaded.contracts, "returns": replace(returns, rules=returns.rules[:-1])})


def test_a_lakehouse_from_before_layouts_were_recorded_asks_for_a_rebuild(loaded):
    loaded.rows("DROP TABLE ops.layout")
    with pytest.raises(pipeline.LayoutChanged):
        pipeline.init(loaded.platform)


def test_no_copy_of_the_landed_files_stays_behind(loaded):
    assert [p for p in (loaded.folder / "cache").rglob("*") if p.is_file()] == []
