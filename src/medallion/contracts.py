"""Table contracts: columns, keys and quality rules, read from contracts/*.yaml."""

import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import yaml

from .config import CONTRACTS

# Load order matters only for readability; every table is independent until Gold.
ORDER = ["customers", "products", "orders", "order_items", "returns", "fx_rates"]


def _number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _day(value: object) -> bool:
    try:
        return isinstance(value, str) and date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


# Each check, with what its `value` must look like.
CHECKS = {
    "required": lambda value: value is None,
    "not_after_change": lambda value: value is None,
    "not_before": _day,
    "min": _number,
    "max": _number,
    "in": lambda value: isinstance(value, list) and value and all(isinstance(v, str) or _number(v) for v in value),
}


def _suits(check: str, value: object, column_type: str) -> bool:
    """The database would refuse the comparison, but only in the first load after a rebuild dropped everything."""
    if check in ("not_before", "not_after_change"):
        return column_type in ("date", "timestamp")
    numeric = column_type in ("bigint", "integer", "double") or column_type.startswith("decimal")
    if check in ("min", "max"):
        return numeric
    if check == "in":
        return all(_number(v) for v in value) if numeric else column_type == "varchar" and not any(map(_number, value))
    return True


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    aliases: tuple[str, ...] = ()
    pii: bool = False


@dataclass(frozen=True)
class Rule:
    id: str
    column: str
    check: str
    value: object = None


@dataclass(frozen=True)
class Contract:
    table: str
    source: str
    format: str
    silver: str
    kind: str
    key: tuple[str, ...]
    columns: dict[str, Column]
    rules: tuple[Rule, ...]
    reconcile: tuple[str, ...] = field(default=())

    @property
    def bronze(self) -> str:
        return f"{self.table}_raw"

    @property
    def known_fields(self) -> set[str]:
        return {n for c in self.columns.values() for n in (c.name, *c.aliases)}


KEYS = {"table", "source", "format", "silver", "kind", "key", "columns", "rules"}  # `reconcile` is optional
NAME = re.compile(r"[a-z][a-z0-9_]*")
RULE_ID = re.compile(r"R[0-9]{2}_[a-z0-9_]+")
TYPE = re.compile(r"varchar|bigint|integer|double|boolean|date|timestamp|decimal\([0-9]+, ?[0-9]+\)")


# Names that DuckDB or Snowflake keep for themselves, and those the pipeline adds to every table.
TAKEN = set(
    """all alter analyse analyze and any array as asc asymmetric between both by case cast check collate column
    connect constraint create cross current current_date current_time current_timestamp current_user default
    deferrable delete desc describe distinct do drop else end except exists false fetch following for foreign from
    full grant group having ilike in increment initially inner insert intersect into is issue join lambda lateral
    leading left like limit localtime localtimestamp minus natural not null of offset on only or order pivot
    pivot_longer pivot_wider placing primary qualify references regexp returning revoke right rlike row rows sample
    select set show some start summarize symmetric table tablesample then to trailing trigger true try_cast union
    unique unpivot update using values variadic view when whenever where window with
    payload failed_rules is_deleted sequence_no op changed_at""".split()
)
# What the data tests compare with the source. Without these the comparison cannot run.
COMPARED = {"orders": {"order_ts", "amount", "status"}, "order_items": {"quantity", "unit_price"}}


def parse(raw: dict) -> Contract:
    """Refuses anything it does not understand. A typo that is quietly ignored costs more than an error."""
    table = raw.get("table")

    def need(condition: object, problem: str) -> None:
        if not condition:
            raise ValueError(f"contract {table}: {problem}")

    need(KEYS <= raw.keys(), f"missing {sorted(KEYS - raw.keys())}")
    need(raw.keys() <= KEYS | {"reconcile"}, f"unknown {sorted(raw.keys() - KEYS - {'reconcile'})}")
    for field_name in ("table", "silver"):
        need(NAME.fullmatch(str(raw[field_name])), f"bad {field_name} {raw[field_name]!r}")
    need(raw["kind"] in {"history", "current"}, f"unknown kind {raw['kind']!r}")
    need(raw["source"] in {"shop", "partner", "fx"}, f"unknown source {raw['source']!r}")
    need(raw["format"] in {"parquet", "jsonl"}, f"unknown format {raw['format']!r}")

    columns = {}
    for name, spec in raw["columns"].items():
        need(NAME.fullmatch(str(name)) and name not in TAKEN, f"bad or reserved column name {name!r}")
        need("type" in spec and spec.keys() <= {"type", "aliases", "pii"}, f"{name}: use type, aliases and pii only")
        need(TYPE.fullmatch(str(spec["type"])), f"{name}: unknown type {spec['type']!r}")
        aliases = spec.get("aliases") or []
        need(isinstance(aliases, list), f"{name}: aliases must be a list, such as [{aliases}]")
        for alias in aliases:
            need(isinstance(alias, str) and not set(alias) & set("\"'\\"), f"{name}: bad alias {alias!r}")
        columns[name] = Column(name, spec["type"].replace(" ", ""), tuple(aliases), spec.get("pii", False))

    rules = []
    for rule in raw["rules"]:
        need(rule.keys() <= {"id", "column", "check", "value"}, f"unknown key in rule {rule}")
        need(RULE_ID.fullmatch(str(rule.get("id"))), f"bad rule id {rule.get('id')!r}")
        need(rule.get("column") in columns and rule.get("check") in CHECKS, f"bad rule {rule}")
        need(CHECKS[rule["check"]](rule.get("value")), f"{rule['id']}: {rule.get('value')!r} does not suit the check")
        suits = _suits(rule["check"], rule.get("value"), columns[rule["column"]].type)
        need(suits, f"{rule['id']}: {rule['check']} does not suit a {columns[rule['column']].type} column")
        rules.append(Rule(rule["id"], rule["column"], rule["check"], rule.get("value")))
    need(len({r.id for r in rules}) == len(rules), "duplicate rule id")
    for part in ("key", "reconcile"):
        names = raw.get(part, [])
        need(isinstance(names, list) and set(names) <= columns.keys(), f"{part} names unknown columns: {names}")
    need(raw["key"], "a key is needed")
    needed = COMPARED.get(table, set())
    need(needed <= set(raw.get("reconcile", [])), f"reconcile needs {sorted(needed)}")
    return Contract(
        table=table,
        source=raw["source"],
        format=raw["format"],
        silver=raw["silver"],
        kind=raw["kind"],
        key=tuple(raw["key"]),
        columns=columns,
        rules=tuple(rules),
        reconcile=tuple(raw.get("reconcile", ())),
    )


def load_contracts(folder: Path | None = None) -> dict[str, Contract]:
    folder = folder or CONTRACTS
    return {t: parse(yaml.safe_load((folder / f"{t}.yaml").read_text(encoding="utf-8"))) for t in ORDER}
