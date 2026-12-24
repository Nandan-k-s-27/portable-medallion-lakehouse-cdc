"""medallion: simulate, extract, load, check and answer.

Exit codes: 0 fine, 1 error, 2 wrong usage, 3 data tests failed and no answers were written, 4 answers
written but a source failed or an alert is open, 5 another run is in progress.
"""

import argparse
import logging
import os
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import httpx

from . import answers, pipeline
from .checks import run_checks
from .config import DATA, env
from .extractor import AlreadyRunning, extract
from .landing import Landing, open_landing
from .platforms import Busy, Platform, open_platform
from .simulator import PROFILES, Simulator

log = logging.getLogger(__name__)

ERROR, CHECKS_FAILED, DEGRADED, BUSY = 1, 3, 4, 5


def _table(names: list[str], rows: list[tuple]) -> None:
    cells = [names, *[["" if v is None else str(v) for v in row] for row in rows]]
    widths = [max(len(row[i]) for row in cells) for i in range(len(names))]
    for number, row in enumerate(cells):
        print("  ".join(value.ljust(width) for value, width in zip(row, widths, strict=True)).rstrip())
        if number == 0:
            print("  ".join("-" * width for width in widths))


def cmd_seed(args) -> int:
    with Simulator() as simulator:
        simulator.seed(args.profile, args.seed)
        print("simulated up to", simulator.run(PROFILES[args.profile].days if args.days is None else args.days))
    return 0


def cmd_simulate(args) -> int:
    with Simulator() as simulator:
        print("simulated up to", simulator.run(args.days))
    return 0


def cmd_extract(_args) -> int:
    started = time.perf_counter()
    manifest = extract(open_landing())
    for name, source in manifest["sources"].items():
        print(f"{manifest['batch_id']}  {name:8} {source['status']:7} {source['rows']:>9} rows", end="  ")
        print(source.get("error", ""))
    for change in manifest["drift"]:
        print(f"schema drift in {change['table']}: new {change['unexpected']}, missing {change['missing']}")
    print(f"extracted in {time.perf_counter() - started:.1f} s")
    return DEGRADED if any(s["status"] != "ok" for s in manifest["sources"].values()) else 0


@contextmanager
def _writable(args) -> Iterator[Platform]:
    """The lakehouse, ready to load. What goes wrong before the first load is put in the run log."""
    with open_platform(args.platform) as platform:
        with _recorded(platform):
            pipeline.init(platform)
        yield platform


@contextmanager
def _recorded(platform: Platform, step: str = "load") -> Iterator[None]:
    try:
        yield
    except Exception as error:
        pipeline.record_failure(platform, step, error)
        raise


def _pending(platform: Platform, landing: Landing) -> list[str]:
    with _recorded(platform):
        return pipeline.pending(platform, landing)


def _readable(args) -> Platform:
    return open_platform(args.platform, read_only=True)


def cmd_load(args) -> int:
    landing = open_landing()
    if args.rebuild:  # without init(): it refuses tables of an older layout, which is what a rebuild is for
        with open_platform(args.platform) as platform, _recorded(platform, "rebuild"):
            print("rebuilt from", pipeline.rebuild(platform, landing), "batches")
        return 0
    if args.replay and args.replay not in landing.batches():
        raise SystemExit(f"There is no batch {args.replay!r} in the landing zone.")
    with _writable(args) as platform:
        return _load(platform, landing, [args.replay] if args.replay else _pending(platform, landing))


def _load(platform: Platform, landing: Landing, batches: list[str]) -> int:
    for batch in batches:
        started = time.perf_counter()
        result = pipeline.load(platform, landing, batch)
        print(
            f"{batch}  {result['landed']:>9} rows  {result['rejected']:>6} quarantined"
            f"  {time.perf_counter() - started:.1f} s"
        )
    if not batches:
        print("nothing to load")
    return 0


def cmd_check(args) -> int:
    with _readable(args) as platform:
        return _check(platform)


def _check(platform: Platform) -> int:
    results = run_checks(platform)
    _table(
        ["group", "test", "status", "severity", "offending"],
        [(r.group, r.name, r.status, r.severity if r.status == "fail" else "", r.offending) for r in results],
    )
    count = {s: sum(r.status == s for r in results) for s in ("pass", "fail", "skip")}
    print(f"\n{count['pass']} passed, {count['fail']} failed, {count['skip']} skipped")
    if count["skip"]:
        print("skipped: a source transaction was open during extraction, so totals cannot be compared")
    failed = {r.severity for r in results if r.status == "fail"}
    return CHECKS_FAILED if "gate" in failed else DEGRADED if "alert" in failed else 0


def cmd_answers(args) -> int:
    """Check first, always: numbers that may be wrong are not written."""
    with _readable(args) as platform:
        checked = _check(platform)
        if checked == CHECKS_FAILED:
            print(f"the answers were not written; any files in {_answers_folder(args)} are from an earlier run")
            return checked
        for path in answers.write(platform, _answers_folder(args)):
            print(path)
    return checked


def _answers_folder(args) -> Path:
    return Path(args.out) if args.out else DATA / "answers" / args.platform


def cmd_compare(args) -> int:
    differ = answers.compare(Path(args.left), Path(args.right))
    print("different: " + ", ".join(differ) if differ else "all five answers are identical")
    return 1 if differ else 0


def cmd_run(args) -> int:
    with _writable(args) as platform:  # a wrong bucket or an old layout: say so before a batch is written
        _pending(platform, open_landing())
    try:
        extracted = cmd_extract(args)
    except AlreadyRunning:
        raise
    except Exception as error:
        with open_platform(args.platform) as platform:
            pipeline.record_failure(platform, "extract", error)
        raise
    cmd_load(args)
    return cmd_answers(args) or extracted


def cmd_status(args) -> int:
    with _readable(args) as platform:
        return _status(platform)


def _status(platform: Platform) -> int:
    print("Last runs")
    _table(
        *platform.columns(
            "SELECT pipeline, batch_id, started_at, status, rows_read, rows_rejected, error"
            " FROM ops.run_log ORDER BY started_at DESC LIMIT 10"
        )
    )
    print("\nSources in the newest batch")
    _table(
        *platform.columns(
            "SELECT source, status, rows_landed, extracted_at, error FROM ops.batch_sources"
            " WHERE batch_id = (SELECT MAX(batch_id) FROM ops.batches) ORDER BY source"
        )
    )
    print("\nQuarantine")
    _table(
        *platform.columns(
            "SELECT source_table, failed_rules, COUNT(*) AS total_rows,"
            " SUM(CASE WHEN resolved_at IS NULL THEN 1 ELSE 0 END) AS still_open"
            " FROM quarantine.rejected_rows GROUP BY source_table, failed_rules ORDER BY 1, 2"
        )
    )
    return 0


def cmd_history(args) -> int:
    with _readable(args) as platform:
        _table(
            *platform.columns(
                "SELECT city, segment, valid_from, valid_to, is_current, is_deleted FROM gold.dim_customer"
                f" WHERE customer_id = {int(args.customer_id)} ORDER BY valid_from"
            )
        )
    return 0


def cmd_move(args) -> int:
    with Simulator() as simulator:
        simulator.move_customer(args.customer_id, args.city)
    return 0


def cmd_drift(args) -> int:
    response = httpx.put(f"{env('PARTNER_URL')}/admin/drift/{args.mode}", timeout=10)
    response.raise_for_status()
    print("partner API drift mode:", response.json()["drift"])
    return 0


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(prog="medallion", description=__doc__)
    commands = parser.add_subparsers(required=True, metavar="command")

    def add(name, handler, text, platform=False):
        command = commands.add_parser(name, help=text)
        command.set_defaults(handler=handler, replay=None, rebuild=False, out=None)
        if platform:
            command.add_argument("--platform", choices=["duckdb", "snowflake"], default="duckdb")
        return command

    seed = add("seed", cmd_seed, "fill the empty source database with history")
    seed.add_argument("--profile", choices=PROFILES, default="small")
    seed.add_argument("--seed", type=int, default=42)
    seed.add_argument("--days", type=int)
    add("simulate", cmd_simulate, "trade for some more days").add_argument("--days", type=int, default=1)
    add("extract", cmd_extract, "land one batch of changes")
    load = add("load", cmd_load, "load every landed batch that is not loaded yet", platform=True)
    load = load.add_mutually_exclusive_group()
    load.add_argument("--replay", metavar="BATCH", help="load one batch again")
    load.add_argument("--rebuild", action="store_true", help="drop all layers and load every batch again")
    add("check", cmd_check, "run the data tests", platform=True)
    add("answers", cmd_answers, "write the five answers as CSV", platform=True).add_argument("--out")
    add("run", cmd_run, "extract, load, check and answer", platform=True)
    add("status", cmd_status, "show recent runs and the quarantine", platform=True)
    add("history", cmd_history, "show a customer's versions", platform=True).add_argument("customer_id", type=int)
    move = add("move-customer", cmd_move, "change a customer's city in the source")
    move.add_argument("customer_id", type=int)
    move.add_argument("city")
    drift = add("drift", cmd_drift, "change the partner API's schema")
    drift.add_argument("mode", choices=["none", "add_column", "rename_column", "type_change"])
    compare = add("compare", cmd_compare, "compare two folders of answers")
    compare.add_argument("left")
    compare.add_argument("right")

    args = parser.parse_args(argv)
    try:
        return args.handler(args)
    except (AlreadyRunning, Busy) as error:
        log.error("%s", error)
        return BUSY
    except Exception as error:
        log.error("%s: %s", type(error).__name__, error, exc_info=bool(os.environ.get("MEDALLION_DEBUG")))
        return ERROR


if __name__ == "__main__":
    sys.exit(main())
