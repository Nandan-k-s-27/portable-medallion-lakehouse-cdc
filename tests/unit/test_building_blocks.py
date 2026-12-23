import copy

import pytest
import sqlglot
import yaml

from medallion import answers, sqlgen
from medallion.config import ROOT
from medallion.contracts import load_contracts, parse
from medallion.landing import LocalLanding
from medallion.platforms import SnowflakePlatform, bind, split_sql

RETURNS = yaml.safe_load((ROOT / "contracts/returns.yaml").read_text(encoding="utf-8"))


@pytest.mark.parametrize(
    "change",
    [
        lambda c: c.update(kind="snapshot"),
        lambda c: c.update(key=["nope"]),
        lambda c: c["rules"].append({"id": "R99", "column": "nope", "check": "required"}),
        lambda c: c["rules"].append({"id": "R99", "column": "quantity", "check": "looks_fine"}),
        lambda c: c["rules"].append(dict(c["rules"][0])),
    ],
)
def test_a_contract_with_a_mistake_is_refused(change):
    broken = copy.deepcopy(RETURNS)
    change(broken)
    with pytest.raises(ValueError):
        parse(broken)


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
