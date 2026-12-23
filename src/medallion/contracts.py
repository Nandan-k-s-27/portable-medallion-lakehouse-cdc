"""Table contracts: columns, keys and quality rules, read from contracts/*.yaml."""

from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .config import ROOT

# Load order matters only for readability; every table is independent until Gold.
ORDER = ["customers", "products", "orders", "order_items", "returns", "fx_rates"]
CHECKS = {"required", "min", "in", "not_after_change"}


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


def parse(raw: dict) -> Contract:
    columns = {
        name: Column(name, spec["type"], tuple(spec.get("aliases") or ()), spec.get("pii", False))
        for name, spec in raw["columns"].items()
    }
    rules = tuple(Rule(r["id"], r["column"], r["check"], r.get("value")) for r in raw["rules"])
    if raw["kind"] not in {"history", "current"}:
        raise ValueError(f"{raw['table']}: unknown kind {raw['kind']!r}")
    if len({r.id for r in rules}) != len(rules):
        raise ValueError(f"{raw['table']}: duplicate rule id")
    for rule in rules:
        if rule.column not in columns or rule.check not in CHECKS:
            raise ValueError(f"{raw['table']}: bad rule {rule}")
    missing = [k for k in raw["key"] if k not in columns]
    if missing:
        raise ValueError(f"{raw['table']}: key columns not declared: {missing}")
    return Contract(
        table=raw["table"],
        source=raw["source"],
        format=raw["format"],
        silver=raw["silver"],
        kind=raw["kind"],
        key=tuple(raw["key"]),
        columns=columns,
        rules=rules,
        reconcile=tuple(raw.get("reconcile", ())),
    )


def load_contracts(folder: Path | None = None) -> dict[str, Contract]:
    folder = folder or ROOT / "contracts"
    return {t: parse(yaml.safe_load((folder / f"{t}.yaml").read_text(encoding="utf-8"))) for t in ORDER}
