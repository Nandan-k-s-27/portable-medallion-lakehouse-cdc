"""Bronze to Gold for one batch, in one transaction. The same steps run on every platform."""

import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path

from . import sqlgen
from .config import DATA
from .contracts import Contract, load_contracts
from .landing import Landing
from .platforms import SCHEMAS, SQL, Platform

log = logging.getLogger(__name__)

QUARANTINE_ALERT = 0.01


def init(platform: Platform, contracts: dict[str, Contract] | None = None) -> None:
    """Create whatever is missing. Safe to run every time."""
    contracts = contracts or load_contracts()
    for schema in SCHEMAS:
        platform.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    for contract in contracts.values():
        for statement in sqlgen.ddl(contract, platform.dialect):
            platform.execute(statement)
    platform.script(SQL / "schema.sql", json_type=platform.dialect.json_type)
    platform.script(SQL / "gold/01_dim_date.sql")
    platform.script(SQL / "gold/02_unknown_members.sql")
    for contract in contracts.values():
        platform.execute(sqlgen.current_view(contract, platform.dialect))
    for path in sorted((SQL / "questions").glob("*.sql")):
        platform.script(path)


def pending(platform: Platform, landing: Landing) -> list[str]:
    done = {row[0] for row in platform.execute("SELECT batch_id FROM ops.batches")}
    return [b for b in landing.batches() if b not in done]


def load(
    platform: Platform,
    landing: Landing,
    batch: str,
    contracts: dict[str, Contract] | None = None,
    cache: Path | None = None,
) -> dict:
    """Load or replay one batch. Replaying a batch changes nothing unless a contract changed."""
    contracts = contracts or load_contracts()
    run_id, started = uuid.uuid4().hex, _now()
    try:
        manifest = landing.manifest(batch)
        files = [(f, landing.fetch(batch, f, cache or DATA / "cache")) for f in manifest["files"]]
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
    if result["landed"] and result["rejected"] / result["landed"] > QUARANTINE_ALERT:
        log.warning("%s: %d of %d rows quarantined", batch, result["rejected"], result["landed"])
    return result


def _load(platform: Platform, manifest: dict, files: list, contracts: dict[str, Contract]) -> dict:
    batch, loaded_at = manifest["batch_id"], _now()
    rejected = 0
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
        rejected += platform.execute(f"SELECT COUNT(*) FROM work.staged_{contract.table} WHERE failed_rules <> ''")[0][
            0
        ]

    for path in sorted((SQL / "gold").glob("*.sql"))[2:]:  # the first two are one-time, see init()
        platform.script(path)

    landed = sum(entry["rows"] for entry, _ in files)
    for table in ("batches", "batch_sources", "source_totals"):
        platform.run(f"DELETE FROM ops.{table} WHERE batch_id = :batch_id", batch_id=batch)
    totals = manifest["source_totals"]
    platform.execute(
        f"INSERT INTO ops.batches VALUES ('{batch}', {int(manifest['batch_no'])}, '{manifest['extracted_at']}',"
        f" '{loaded_at}', {totals['consistent']}, {landed}, {rejected})"
    )
    platform.execute(
        "INSERT INTO ops.batch_sources VALUES "
        + ", ".join(
            f"('{batch}', '{name}', '{s['status']}', {int(s['rows'])}, '{manifest['extracted_at']}')"
            for name, s in manifest["sources"].items()
        )
    )
    platform.execute(
        "INSERT INTO ops.source_totals VALUES "
        + ", ".join(f"('{batch}', '{m}', '{grain}', {value})" for m, grain, value in totals["metrics"])
    )
    return {"batch": batch, "landed": landed, "rejected": rejected}


def rebuild(platform: Platform, landing: Landing, **kwargs) -> int:
    """Recreate everything after Bronze from the landed batches. For changed rules or models."""
    batches = landing.batches()
    tables = platform.execute(
        "SELECT table_schema, table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE'"
    )
    for schema, table in tables:
        if schema.lower() in SCHEMAS and (schema.lower(), table.lower()) != ("ops", "run_log"):
            platform.execute(f"DROP TABLE {schema}.{table} CASCADE")
    init(platform, kwargs.get("contracts"))
    for batch in batches:
        load(platform, landing, batch, **kwargs)
    return len(batches)


def _log_run(platform: Platform, run_id, pipeline, batch, started, read, written, rejected, status, error):
    message = "NULL" if error is None else "'" + error[:1000].replace("'", "''") + "'"
    platform.execute(
        f"INSERT INTO ops.run_log VALUES ('{run_id}', '{pipeline}', '{batch}', '{started}', '{_now()}',"
        f" {read}, {written}, {rejected}, '{status}', {message})"
    )


def _now() -> str:
    return datetime.now(UTC).replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
