"""Bronze to Gold for one batch, in one transaction. The same steps run on every platform."""

import hashlib
import logging
import re
import shutil
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

from . import sqlgen
from .config import DATA
from .contracts import Contract, load_contracts
from .landing import BATCH_ID, Landing
from .manifest import checked
from .platforms import SCHEMAS, SQL, Platform, split_sql

log = logging.getLogger(__name__)

QUARANTINE_ALERT = 0.01


ONE_TIME = [SQL / "gold/01_dim_date.sql", SQL / "gold/02_unknown_members.sql"]
BUILD = [SQL / f"gold/{name}.sql" for name in ("03_dim_customer", "04_dim_product", "05_fact_sales")]


class LandingReplaced(ValueError):
    """The landing zone is not the one this lakehouse was loaded from."""


class LayoutChanged(ValueError):
    """The tables do not have the shape that the contracts and the SQL expect."""


def init(platform: Platform, contracts: dict[str, Contract] | None = None) -> None:
    """Create whatever is missing. Safe to run every time."""
    contracts = contracts or load_contracts()
    for schema in SCHEMAS:
        platform.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    _check_layout(platform, contracts)
    for contract in contracts.values():
        for statement in sqlgen.ddl(contract, platform.dialect):
            platform.execute(statement)
    platform.script(SQL / "schema.sql", json_type=platform.dialect.json_type)
    for path in ONE_TIME:
        platform.script(path)
    for contract in contracts.values():
        platform.execute(sqlgen.current_view(contract, platform.dialect))
    for path in sorted((SQL / "questions").glob("*.sql")):
        platform.script(path)


def _definitions(platform: Platform, contracts: dict[str, Contract]) -> list[str]:
    """Every statement that shapes a table. The order of the columns in a contract has no meaning."""
    ordered = [replace(c, columns=dict(sorted(c.columns.items()))) for c in contracts.values()]
    statements = [s for c in ordered for s in sqlgen.ddl(c, platform.dialect)]
    for path in (SQL / "schema.sql", *ONE_TIME):
        statements += split_sql(path.read_text(encoding="utf-8"))
    return statements


def _tables(platform: Platform, contracts: dict[str, Contract]) -> set[tuple[str, str]]:
    """The tables a rebuild replaces: ours, not what somebody put next to them. The run log is a diary and stays."""
    created = re.compile(r"CREATE TABLE IF NOT EXISTS (\w+)\.(\w+)")
    ours = {m.groups() for s in _definitions(platform, contracts) if (m := created.match(s))} | {("ops", "layout")}
    found = platform.execute(
        "SELECT table_schema, table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE'"
    )
    return {(schema.lower(), table.lower()) for schema, table in found} & ours - {("ops", "run_log")}


def _check_layout(platform: Platform, contracts: dict[str, Contract]) -> None:
    """CREATE TABLE IF NOT EXISTS keeps an old table as it is, so a changed column has to be noticed here."""
    layout = hashlib.md5("\n".join(_definitions(platform, contracts)).encode()).hexdigest()
    existing = _tables(platform, contracts) - {("ops", "layout")}
    platform.execute("CREATE TABLE IF NOT EXISTS ops.layout (fingerprint VARCHAR)")
    recorded = {row[0] for row in platform.execute("SELECT fingerprint FROM ops.layout")}
    if recorded == {layout}:
        return
    if existing:
        raise LayoutChanged(
            "the tables were created for other contracts or an older version of this project, or a rebuild was cut off."
            " Run `medallion load --rebuild` to create them again from the landing zone"
        )
    platform.execute("DELETE FROM ops.layout")
    platform.execute(f"INSERT INTO ops.layout VALUES ('{layout}')")


def pending(platform: Platform, landing: Landing) -> list[str]:
    published = landing.batches()
    _check_same_landing(platform, landing, published)
    done = {row[0] for row in platform.execute("SELECT batch_id FROM ops.batches")}
    return [b for b in published if b not in done]


REPLACED = (
    "Batch numbers start again when manifests are deleted, so new files would be taken for loaded ones."
    " Check S3_BUCKET and LANDING. If the landing zone is right, run `medallion extract`, which fetches the"
    " missing changes again, and then `medallion load --rebuild`"
)


def _check_same_landing(platform: Platform, landing: Landing, published: list[str]) -> None:
    loaded = platform.execute("SELECT batch_id, extracted_at FROM ops.batches ORDER BY batch_no DESC")
    missing = sorted({batch for batch, _ in loaded} - set(published)) or _gaps(published)
    if missing:
        raise LandingReplaced(f"{', '.join(missing[:5])} is not in the landing zone. {REPLACED}")
    if loaded:
        _check_same_batch(loaded[0][0], landing.manifest(loaded[0][0])["extracted_at"], loaded[0][1])


def _gaps(published: list[str]) -> list[str]:
    """Batches are numbered without gaps, so a missing number is a batch that got lost."""
    newest = int(published[-1][1:]) if published else 0
    return sorted({f"b{number:06d}" for number in range(1, newest + 1)} - set(published))


def _check_same_batch(batch: str, landed_at: str, loaded_at: datetime) -> None:
    if datetime.fromisoformat(landed_at) != loaded_at:
        raise LandingReplaced(f"{batch} in the landing zone is not the {batch} that was loaded. {REPLACED}")


def load(
    platform: Platform,
    landing: Landing,
    batch: str,
    contracts: dict[str, Contract] | None = None,
    cache: Path | None = None,
) -> dict:
    """Load or replay one batch. Replaying a batch changes nothing unless a contract changed."""
    if not BATCH_ID.fullmatch(batch):
        raise ValueError(f"{batch!r} is not a batch. They look like b000001")
    contracts = contracts or load_contracts()
    run_id, started = uuid.uuid4().hex, _now()
    try:
        cache = cache or DATA / "cache"
        manifest = checked(batch, landing.manifest(batch), contracts)
        for (extracted_at,) in platform.execute(f"SELECT extracted_at FROM ops.batches WHERE batch_id = '{batch}'"):
            _check_same_batch(batch, manifest["extracted_at"], extracted_at)
        files = [(f, landing.fetch(batch, f, cache)) for f in manifest["files"]]
        platform.execute("BEGIN TRANSACTION")
        try:
            result = _load(platform, manifest, files, contracts)
            platform.execute("COMMIT")
        except BaseException:
            platform.execute("ROLLBACK")
            raise
    except Exception as error:
        _log_run(platform, run_id, "load", batch, started, 0, 0, 0, "failed", str(error))
        raise
    good = result["landed"] - result["rejected"]
    _log_run(platform, run_id, "load", batch, started, result["landed"], good, result["rejected"], "ok", None)
    for table, (landed, rejected, new, *_) in result["tables"].items():
        if new and rejected / landed > QUARANTINE_ALERT:
            log.warning("%s, %s: %d of %d rows quarantined", batch, table, rejected, landed)
    shutil.rmtree(cache / batch, ignore_errors=True)  # the landing zone has the files; no second copy of them
    return result


def _load(platform: Platform, manifest: dict, files: list, contracts: dict[str, Contract]) -> dict:
    batch, loaded_at = manifest["batch_id"], _now()
    tables = {}
    for contract in contracts.values():
        platform.run(f"DELETE FROM bronze.{contract.bronze} WHERE _batch_id = :batch_id", batch_id=batch)
        mine = [(entry, local) for entry, local in files if entry["table"] == contract.table]
        for entry, local in mine:
            platform.load_file(contract.table, batch, entry, local, loaded_at)
        expected = sum(entry["rows"] for entry, _ in mine)
        actual = platform.run(
            f"SELECT COUNT(*) FROM bronze.{contract.bronze} WHERE _batch_id = :batch_id", batch_id=batch
        )[0][0]
        if actual != expected:
            raise ValueError(f"{batch}/{contract.table}: manifest says {expected} rows, Bronze has {actual}")
        for statement in sqlgen.silver(contract, platform.dialect):
            platform.run(statement, batch_id=batch, loaded_at=loaded_at)
        rejected = platform.execute(f"SELECT COUNT(*) FROM work.staged_{contract.table} WHERE failed_rules <> ''")
        new = platform.run(
            "SELECT COUNT(*) FROM quarantine.rejected_rows WHERE _batch_id = :batch_id"
            f" AND rejected_at = CAST(:loaded_at AS TIMESTAMP) AND source_table = '{contract.table}'",
            batch_id=batch,
            loaded_at=loaded_at,
        )
        if expected:
            fresh = _first_time(platform, contract, batch) if contract.source != "shop" else (expected, rejected[0][0])
            tables[contract.table] = (expected, rejected[0][0], new[0][0], *fresh)

    for path in BUILD:
        platform.script(path)

    landed, rejected, new_rejects = (sum(t[i] for t in tables.values()) for i in range(3))
    for table in ("batches", "batch_sources", "batch_tables", "source_totals"):
        platform.run(f"DELETE FROM ops.{table} WHERE batch_id = :batch_id", batch_id=batch)
    totals = manifest["source_totals"]
    platform.execute(
        "INSERT INTO ops.batches"
        " (batch_id, batch_no, extracted_at, loaded_at, totals_consistent, rows_landed, rows_rejected)"
        f" VALUES ('{batch}', {manifest['batch_no']}, '{manifest['extracted_at']}',"
        f" '{loaded_at}', {totals['consistent']}, {landed}, {rejected})"
    )
    platform.execute(
        "INSERT INTO ops.batch_sources (batch_id, source, status, rows_landed, extracted_at, error) VALUES "
        + ", ".join(
            f"('{batch}', '{name}', '{s['status']}', {s['rows']}, '{manifest['extracted_at']}',"
            f" {platform.dialect.text(s['error']) if s['error'] else 'NULL'})"
            for name, s in manifest["sources"].items()
        )
    )
    if tables:
        platform.execute(
            "INSERT INTO ops.batch_tables (batch_id, table_name, new_rows, new_rejected) VALUES "
            + ", ".join(f"('{batch}', '{name}', {counts[3]}, {counts[4]})" for name, counts in tables.items())
        )
    if totals["metrics"]:
        platform.execute(
            "INSERT INTO ops.source_totals (batch_id, metric, grain, value) VALUES "
            + ", ".join(
                f"('{batch}', '{name}', '{grain}', {'NULL' if value is None else format(value, 'f')})"
                for name, grain, value in totals["metrics"]
            )
        )
    return {"batch": batch, "landed": landed, "rejected": rejected, "new_rejects": new_rejects, "tables": tables}


def _first_time(platform: Platform, contract: Contract, batch: str) -> tuple[int, int]:
    """Rows no earlier batch had, and how many of them were rejected. An API's last rows arrive in every batch;
    counting them would hide that everything new is broken."""
    return platform.run(
        "SELECT COUNT(*), COUNT(CASE WHEN s.failed_rules <> '' THEN 1 END)"
        f" FROM work.staged_{contract.table} AS s LEFT JOIN ("
        f"SELECT DISTINCT sequence_no FROM bronze.{contract.bronze} WHERE _batch_id < :batch_id"
        ") AS b ON b.sequence_no = s.sequence_no WHERE b.sequence_no IS NULL",
        batch_id=batch,
    )[0]


def rebuild(
    platform: Platform, landing: Landing, contracts: dict[str, Contract] | None = None, cache: Path | None = None
) -> int:
    """Drop everything except the run log and load every landed batch again.

    For changed contracts or models. Nothing is dropped until every file it needs is here and intact.
    Until the last batch is loaded, readers see part of the history.
    """
    contracts, cache = contracts or load_contracts(), cache or DATA / "cache"
    batches, existing = landing.batches(), _tables(platform, contracts)
    if not batches:
        raise LandingReplaced("the landing zone has no batches, so nothing was dropped. Check S3_BUCKET and LANDING")
    missing = _gaps(batches)
    if not missing and ("ops", "batches") in existing:
        loaded = platform.execute("SELECT batch_id, extracted_at FROM ops.batches")
        missing = sorted({batch for batch, _ in loaded} - set(batches))
        # A landing zone that was wound back is whole again once the extractor has run: it reads on from the
        # last manifest that is there, so the newest batch holds everything the missing ones did.
        if missing and _extracted_at(landing, batches[-1]) > max(at for _, at in loaded):
            missing = []
    if missing:
        raise LandingReplaced(
            f"nothing was dropped: the landing zone lacks {', '.join(missing[:5])}. Restore it, or delete every"
            " later batch too and run `medallion extract` to fetch their changes again"
        )
    for batch in batches:
        for entry in checked(batch, landing.manifest(batch), contracts)["files"]:
            landing.fetch(batch, entry, cache)

    # The layout goes first: without it nothing but another rebuild will touch what an interrupted one left.
    names = sorted(existing, key=lambda t: (t != ("ops", "layout"), t))
    if platform.transactional_ddl:
        platform.execute("BEGIN TRANSACTION")
    try:
        for schema, table in names:
            platform.execute(f"DROP TABLE {schema}.{table} CASCADE")
        if platform.transactional_ddl:
            platform.execute("COMMIT")
    except BaseException:
        if platform.transactional_ddl:
            platform.execute("ROLLBACK")
        raise
    init(platform, contracts)
    # The data test `rebuild_finished` reads this: half of the history must not pass for all of it.
    _log_run(platform, uuid.uuid4().hex, "rebuild", batches[-1], _now(), 0, 0, 0, "started", None)
    for batch in batches:
        load(platform, landing, batch, contracts, cache)
    return len(batches)


def _extracted_at(landing: Landing, batch: str) -> datetime:
    return datetime.fromisoformat(landing.manifest(batch)["extracted_at"])


def record_failure(platform: Platform, step: str, error: Exception) -> None:
    """Put a failure outside the loader into the run log, where `medallion status` shows it."""
    now, message = _now(), f"{type(error).__name__}: {error}"
    try:
        _log_run(platform, uuid.uuid4().hex, step, "", now, 0, 0, 0, "failed", message)
    except Exception as second:  # the first error is the one to report
        log.warning("the failure could not be written to the run log: %s", second)


def _log_run(platform: Platform, run_id, pipeline, batch, started, read, written, rejected, status, error):
    message = "NULL" if error is None else platform.dialect.text(error[:1000])
    platform.execute(
        f"INSERT INTO ops.run_log VALUES ('{run_id}', '{pipeline}', '{batch}', '{started}', '{_now()}',"
        f" {read}, {written}, {rejected}, '{status}', {message})"
    )


def _now() -> str:
    return datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
