import copy
from dataclasses import replace

import pytest
import sqlglot
import yaml

from medallion import answers, sqlgen
from medallion.config import ROOT
from medallion.contracts import load_contracts, parse
from medallion.landing import LocalLanding
from medallion.platforms import SnowflakePlatform, bind, split_sql

from .conftest import returned

RETURNS = yaml.safe_load((ROOT / "contracts/returns.yaml").read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "change",
    [
        lambda c: c.update(kind="snapshot"),
        lambda c: c.update(key=["nope"]),
        lambda c: c["rules"].append({"id": "R99", "column": "nope", "check": "required"}),
        lambda c: c["rules"].append({"id": "R99", "column": "quantity", "check": "looks_fine"}),
        lambda c: c["rules"].append(dict(c["rules"][0])),
        lambda c: c["columns"]["quantity"].update(aliases="qty"),  # would become q, t and y
        lambda c: c["columns"]["quantity"].update(alias=["qty"]),
        lambda c: c["columns"]["quantity"].update(aliases=['q"ty']),
        lambda c: c["columns"]["quantity"].update(type="intger"),
        lambda c: c["columns"].update({"Order Id": {"type": "bigint"}}),
        lambda c: c.update(format="csv"),
        lambda c: c.update(source="partnr"),
        lambda c: c.update(reconcile=["nope"]),
        lambda c: c.update(ruls=[]),
        lambda c: c.pop("key"),
        lambda c: c["rules"].append({"id": "R99_x", "column": "reason", "check": "in", "value": "size"}),
        lambda c: c["rules"].append({"id": "R99_x", "column": "quantity", "check": "min"}),
        lambda c: c["rules"].append({"id": "R99_x", "column": "quantity", "check": "max", "value": "9"}),
        lambda c: c["rules"].append({"id": "R99_x", "column": "returned_at", "check": "not_before", "value": "soon"}),
        lambda c: c["rules"].append({"id": "it's", "column": "quantity", "check": "required"}),
        # these used to pass, and broke the first load after a rebuild had dropped everything
        lambda c: c["rules"].append({"id": "R99_x", "column": "reason", "check": "min", "value": 1}),
        lambda c: c["rules"].append({"id": "R99_x", "column": "reason", "check": "not_before", "value": "2020-01-01"}),
        lambda c: c["rules"].append({"id": "R99_x", "column": "quantity", "check": "not_after_change"}),
        lambda c: c["rules"].append({"id": "R99_x", "column": "quantity", "check": "in", "value": ["one"]}),
        lambda c: c["rules"].append({"id": "R99_x", "column": "reason", "check": "in", "value": [1]}),
        lambda c: c["columns"].update(order={"type": "bigint"}),
        lambda c: c["columns"].update(minus={"type": "bigint"}),
        lambda c: c["columns"].update(payload={"type": "varchar"}),
        lambda c: c.update(table="order_items"),  # without the totals that are compared with the source
    ],
)
def test_a_contract_with_a_mistake_is_refused(change):
    broken = copy.deepcopy(RETURNS)
    change(broken)
    with pytest.raises(ValueError):
        parse(broken)


@pytest.mark.parametrize("alias", ["return.qty", "return-qty", "return qty", "Menge"])
def test_a_partner_may_call_a_field_anything(lake, alias):
    quantity = replace(lake.contracts["returns"].columns["quantity"], aliases=(alias,))
    returns = lake.contracts["returns"]
    contracts = {**lake.contracts, "returns": replace(returns, columns={**returns.columns, "quantity": quantity})}
    payload = returned(1)
    payload[alias] = payload.pop("quantity")
    lake.load(lake.land(("returns", "U", "2025-04-01 00:00:00", payload)), contracts=contracts)
    assert lake.rows("SELECT quantity FROM silver.returns") == [(1,)]


def test_bind_quotes_values_leaves_casts_alone_and_refuses_injection():
    assert bind("SELECT x::VARCHAR WHERE b = :batch_id", batch_id="b000001") == (
        "SELECT x::VARCHAR WHERE b = 'b000001'"
    )
    with pytest.raises(ValueError):
        bind("SELECT :batch_id", batch_id="b1'; DROP TABLE x; --")


def test_split_sql_ignores_semicolons_in_comments():
    assert split_sql("SELECT 1; -- one; two\nSELECT 2;\n") == ["SELECT 1", "SELECT 2"]


def test_only_published_batches_are_visible(tmp_path):
    landing = LocalLanding(tmp_path)
    landing.put("batches/b000001/manifest.json", b"{}")
    landing.put("batches/b000002/orders/part-0000.parquet", b"half")
    landing.put("batches/notabatch/manifest.json", b"{}")
    assert landing.batches() == ["b000001"]


def test_every_snowflake_statement_parses_as_snowflake():
    statements = []
    for contract in load_contracts().values():
        statements += sqlgen.ddl(contract, sqlgen.SNOWFLAKE)
        statements += [
            bind(s, batch_id="b000001", loaded_at="2026-01-01") for s in sqlgen.silver(contract, sqlgen.SNOWFLAKE)
        ]
        statements.append(sqlgen.current_view(contract, sqlgen.SNOWFLAKE))
        entry = {"format": contract.format, "path": "x"}
        statements.append(
            SnowflakePlatform.copy_statement(contract.table, "b000001", entry, "@ops.landing/b/t", "p", "2026-01-01")
        )
    for path in [*(ROOT / "sql").rglob("*.sql"), *(ROOT / "platforms/snowflake").glob("*.sql")]:
        statements += [bind(s, json_type="VARIANT") for s in split_sql(path.read_text(encoding="utf-8"))]
    assert len(statements) > 60
    for statement in statements:
        sqlglot.parse_one(statement, dialect="snowflake")


def test_compare_reports_the_answer_that_differs(tmp_path):
    for side in ("a", "b"):
        (tmp_path / side).mkdir()
        for name in answers.QUESTIONS:
            (tmp_path / side / f"{name}.csv").write_text("same")
    assert answers.compare(tmp_path / "a", tmp_path / "b") == []
    (tmp_path / "b/q3_top_products.csv").write_text("other")
    assert answers.compare(tmp_path / "a", tmp_path / "b") == ["q3_top_products"]
