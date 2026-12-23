"""medallion: simulate, extract, load, check and answer."""

import argparse
import logging
import sys
import time
from pathlib import Path

import httpx

from . import answers, pipeline
from .checks import run_checks
from .config import DATA, env
from .extractor import extract
from .landing import open_landing
from .platforms import Platform, open_platform
from .simulator import PROFILES, Simulator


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
    return 0


def _with_platform(args) -> Platform:
    platform = open_platform(args.platform)
    pipeline.init(platform)
    return platform


def cmd_load(args) -> int:
    platform, landing = _with_platform(args), open_landing()
    if args.rebuild:
        print("rebuilt from", pipeline.rebuild(platform, landing), "batches")
        return 0
    batches = [args.replay] if args.replay else pipeline.pending(platform, landing)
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
    results = run_checks(_with_platform(args))
    _table(["group", "test", "status", "offending"], [(r.group, r.name, r.status, r.offending) for r in results])
    count = {s: sum(r.status == s for r in results) for s in ("pass", "fail", "skip")}
    print(f"\n{count['pass']} passed, {count['fail']} failed, {count['skip']} skipped")
    if count["skip"]:
        print("skipped: a source transaction was open during extraction, so totals cannot be compared")
    return 1 if count["fail"] else 0


def cmd_answers(args) -> int:
    folder = Path(args.out) if args.out else DATA / "answers" / args.platform
    for path in answers.write(_with_platform(args), folder):
        print(path)
    return 0


def cmd_compare(args) -> int:
    differ = answers.compare(Path(args.left), Path(args.right))
    print("different: " + ", ".join(differ) if differ else "all five answers are identical")
    return 1 if differ else 0


def cmd_run(args) -> int:
    return cmd_extract(args) or cmd_load(args) or cmd_check(args) or cmd_answers(args)


def cmd_status(args) -> int:
    platform = _with_platform(args)
    print("Last runs")
    _table(
        *platform.columns(
            "SELECT batch_id, started_at, status, rows_read, rows_rejected, error"
            " FROM ops.run_log ORDER BY started_at DESC LIMIT 10"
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
    _table(
        *_with_platform(args).columns(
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
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(message)s")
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
    load.add_argument("--replay", metavar="BATCH", help="load one batch again")
    load.add_argument("--rebuild", action="store_true", help="drop all layers and load every batch again")
    add("check", cmd_check, "run the 40 data tests", platform=True)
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
    return args.handler(args)


if __name__ == "__main__":
    sys.exit(main())
