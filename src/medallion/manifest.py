"""Checks a manifest before anything believes it.

The landing zone is storage that other programs can reach, and what a manifest says ends up in SQL and
in file paths. So a manifest is input: every field is checked here, once, and nowhere else.
"""

import re
from datetime import datetime
from decimal import Decimal, InvalidOperation

from .contracts import Contract

SOURCES = {"shop", "partner", "fx"}
NAME = re.compile(r"[a-z_]{1,40}")
GRAIN = re.compile(r"[0-9A-Za-z .:+-]{1,40}")
SHA256 = re.compile(r"[0-9a-f]{64}")


def checked(batch: str, raw: object, contracts: dict[str, Contract]) -> dict:
    """The fields the loader uses, with their types known. Raises ValueError for anything odd."""
    try:
        return _checked(batch, raw, contracts)
    except (AttributeError, KeyError, TypeError, ValueError, InvalidOperation) as error:
        raise ValueError(f"the manifest of {batch} is not valid: {type(error).__name__}: {error}") from error


def _checked(batch: str, raw: dict, contracts: dict[str, Contract]) -> dict:
    _expect(raw["batch_id"] == batch, "batch_id", raw["batch_id"])
    _expect(_count(raw["batch_no"]) == int(batch[1:]), "batch_no", raw["batch_no"])
    sources = {}
    for name, source in raw["sources"].items():
        _expect(name in SOURCES, "source", name)
        _expect(source["status"] in {"ok", "failed"}, "status", source["status"])
        error = str(source.get("error") or "")[:500]
        sources[name] = {"status": source["status"], "rows": _count(source["rows"]), "error": error}
    totals = raw["source_totals"]
    _expect(isinstance(totals["consistent"], bool), "consistent", totals["consistent"])
    return {
        "batch_id": batch,
        "batch_no": raw["batch_no"],
        "extracted_at": datetime.fromisoformat(raw["extracted_at"]).isoformat(sep=" "),
        "sources": sources,
        "files": [_file(batch, entry, contracts) for entry in raw["files"]],
        "source_totals": {
            "consistent": totals["consistent"],
            "metrics": [_metric(*metric) for metric in totals["metrics"]],
        },
    }


def _file(batch: str, entry: dict, contracts: dict[str, Contract]) -> dict:
    _expect(entry["table"] in contracts, "table", entry["table"])
    contract = contracts[entry["table"]]
    _expect(entry["format"] == contract.format, "format", entry["format"])
    name = rf"batches/{batch}/{contract.table}/part-\d{{4,}}\.{contract.format}"
    _expect(re.fullmatch(name, entry["path"], re.ASCII), "path", entry["path"])
    _expect(SHA256.fullmatch(entry["sha256"]), "sha256", entry["sha256"])
    return {
        "table": contract.table,
        "format": contract.format,
        "path": entry["path"],
        "rows": _count(entry["rows"]),
        "sha256": entry["sha256"],
    }


def _metric(name: str, grain: str, value: object) -> tuple[str, str, Decimal | None]:
    """A total that is not a number becomes None: it cannot be compared, but it must not block the batch."""
    _expect(NAME.fullmatch(name), "metric", name)
    _expect(GRAIN.fullmatch(grain), "grain", grain)
    number = Decimal(str(value))
    return name, grain, number if number.is_finite() and abs(number) < Decimal(10) ** 36 else None


def _count(value: object) -> int:
    _expect(type(value) is int and value >= 0, "count", value)
    return value


def _expect(condition: object, field: str, value: object) -> None:
    if not condition:
        raise ValueError(f"unexpected {field} {str(value)[:80]!r}")
