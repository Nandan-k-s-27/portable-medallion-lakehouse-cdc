"""Runs the data tests in tests/data/checks.yaml. A test is a query for offending rows."""

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import yaml

from .config import ROOT
from .platforms import Platform


@dataclass(frozen=True)
class Result:
    group: str
    name: str
    status: str  # pass, fail or skip
    offending: int
    severity: str = "gate"  # gate, alert or warn; checks.yaml explains them


def definitions(path: Path | None = None) -> list[dict]:
    groups = yaml.safe_load((path or ROOT / "tests/data/checks.yaml").read_text(encoding="utf-8"))
    return [{"group": group, **check} for group, checks in groups.items() for check in checks]


def run_checks(platform: Platform, as_of: datetime | None = None, only: str | None = None) -> list[Result]:
    now = (as_of or datetime.now(UTC).replace(tzinfo=None)).isoformat(sep=" ", timespec="seconds")
    latest = platform.execute("SELECT totals_consistent FROM ops.batches ORDER BY batch_no DESC LIMIT 1")
    if not latest:
        raise SystemExit("Nothing is loaded yet. Run `medallion run` first.")
    results = []
    for check in definitions():
        if only and check["name"] != only:
            continue
        severity = check.get("severity", "gate")
        if check["group"] == "reconciliation" and not latest[0][0]:
            results.append(Result(check["group"], check["name"], "skip", 0, severity))
            continue
        count = platform.run(f"SELECT COUNT(*) FROM ({check['sql']}) AS offending", as_of=now)[0][0]
        results.append(Result(check["group"], check["name"], "fail" if count else "pass", count, severity))
    return results
