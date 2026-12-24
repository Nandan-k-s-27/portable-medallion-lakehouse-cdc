"""Reads Postgres changes, partner returns and exchange rates into one landed batch.

Three rules keep it correct when it is killed, rerun or raced:

1. Read only the closed transaction window [low_tx, high_tx). Ids are handed out before commit, so
   "id above the last one" loses the rows of any transaction that commits late.
2. The manifest is written last and carries the starting point of the next batch. There is no
   separate watermark to fall out of step with the files.
3. One extractor at a time, enforced by a Postgres advisory lock.
4. The position is only good for the database it came from, so that is checked before reading on.
"""

import hashlib
import io
import json
import logging
import time
from collections import Counter
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta

import httpx
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from .config import ROOT, env, extractor_dsn, optional
from .contracts import load_contracts
from .landing import Landing, batch_id
from .manifest import checked

log = logging.getLogger(__name__)

ROWS_PER_FILE = 200_000
PARTNER_PAGE = 5_000
PARTNER_OVERLAP = 100  # events read again: the partner does not promise that ids become visible in order
FX_OVERLAP_DAYS = 7  # re-read: published rates are occasionally corrected
LOCK_ID = 72_014_001
MAX_EVENT_ID = 2**63 - 1  # what BIGINT holds; one id above it would make the batch impossible to load
LONGEST_WAIT = 30  # seconds, whatever Retry-After asks for

SHOP_TABLES = ["customers", "products", "orders", "order_items"]
SCHEMA = pa.schema(
    [
        ("source_row", pa.int64()),
        ("sequence_no", pa.int64()),
        ("op", pa.string()),
        ("changed_at", pa.string()),
        ("payload", pa.string()),
        ("payload_hash", pa.string()),
    ]
)


class AlreadyRunning(RuntimeError):
    pass


class SourceReplaced(RuntimeError):
    pass


def extract(landing: Landing, dsn: str | None = None) -> dict:
    """Land one batch and return its manifest."""
    dsn = dsn or extractor_dsn()
    with psycopg.connect(dsn, autocommit=True, keepalives_idle=30) as lock:
        if not lock.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_ID,)).fetchone()[0]:
            raise AlreadyRunning("another extractor holds the lock")
        # The lock ends with its connection. If that broke meanwhile, another extractor may be running.
        return _extract(landing, dsn, still_alone=lambda: lock.execute("SELECT 1"))


def _extract(landing: Landing, dsn: str, still_alone: Callable = lambda: None) -> dict:
    published = landing.batches()
    previous = landing.manifest(published[-1]) if published else None
    start = previous["next"] if previous else {"low_tx": "0", "partner_from": 0, "fx_from": env("FX_START")}
    start = {**start, "partner_from": _partner_start(start)}
    start.pop("partner_after", None)
    # FX_START counts after the first batch too: moving it back fetches the older rates.
    # A manifest without `fx_start` does not say how far back the rates go, so they are fetched once more.
    fx_start = min(filter(None, (optional("FX_START"), start.get("fx_start"))), default=start["fx_from"])
    if fx_start != start.get("fx_start"):
        start["fx_from"] = min(fx_start, start["fx_from"])
    number = previous["batch_no"] + 1 if previous else 1
    batch = batch_id(number)

    for leftover in landing.keys(f"batches/{batch}/"):
        log.warning("removing %s, left by a run that did not finish", leftover)
        landing.delete(leftover)

    extracted_at = datetime.now(UTC).replace(tzinfo=None)
    writer = _BatchWriter(landing, batch, extracted_at, still_alone)
    following = dict(start)
    sources = {}

    high_tx, last_change, totals = _shop(writer, dsn, start["low_tx"], start.get("last_change"))
    following |= {"low_tx": high_tx, "last_change": last_change}
    held_since = _held_since(previous, high_tx, ahead=not totals["consistent"])
    if held_since:
        hours = (extracted_at - datetime.fromisoformat(held_since)).total_seconds() / 3600
        totals["metrics"].append(["held_back_hours", "all", f"{hours:.2f}"])
        log.warning("an open transaction in the source holds back every change since %s", held_since)
    sources["shop"] = {"status": "ok"}

    # An outside API being down must not stop the retailer's own data. Its cursor stays put.
    for name, field, read in [
        ("partner", "partner_from", lambda: _partner(writer, start["partner_from"])),
        ("fx", "fx_from", lambda: _fx(writer, start["fx_from"], number)),
    ]:
        try:
            following[field] = read()
            if name == "fx":
                following["fx_start"] = fx_start
            sources[name] = {"status": "ok"}
        except (httpx.HTTPError, httpx.InvalidURL, AttributeError, KeyError, ValueError, TypeError) as error:
            reason = _describe(error)
            log.error("source %s failed: %s", name, reason)
            sources[name] = {"status": "failed", "error": reason}
            writer.discard(name)

    for name, info in sources.items():
        info["rows"] = sum(f["rows"] for f in writer.files if f["source"] == name)

    manifest = {
        "batch_id": batch,
        "batch_no": number,
        "extracted_at": extracted_at.isoformat(sep=" "),
        "window": {"low_tx": start["low_tx"], "high_tx": high_tx},
        "next": following,
        "held_since": held_since,
        "sources": sources,
        "files": writer.files,
        "drift": writer.drift(),
        "source_totals": totals,
    }
    published = json.dumps(manifest, indent=1)
    checked(batch, json.loads(published), writer.contracts)  # never publish what the loader would refuse
    still_alone()
    landing.put(f"batches/{batch}/manifest.json", published.encode())
    return manifest


def _describe(error: Exception) -> str:
    """An error for the log and the manifest. httpx quotes the whole address, which may hold a password."""
    if isinstance(error, httpx.InvalidURL):
        return "InvalidURL: the address in the settings cannot be read"
    if isinstance(error, httpx.HTTPStatusError):
        return f"HTTP {error.response.status_code} from {error.request.url.host}"
    return f"{type(error).__name__}: {error}"[:500]


def _held_since(previous: dict | None, high_tx: str, ahead: bool) -> str | None:
    """Since when an open transaction has kept the window from moving while changes wait behind it."""
    if not previous or not ahead or high_tx != previous["next"]["low_tx"]:
        return None
    return previous.get("held_since") or previous["extracted_at"]


REPLACED = "Was it restored or moved? Nothing was read. See 'The source database was replaced' in docs/runbook.md"


def _check_window(low_tx: str, high_tx: str) -> None:
    """Transaction ids only grow within one Postgres cluster. A restored or migrated database counts
    from its own start, and reading on from the old position would skip its changes without a sound."""
    if int(high_tx) < int(low_tx):
        raise SourceReplaced(
            f"the last batch ended at transaction {low_tx}, the source is only at {high_tx}. {REPLACED}"
        )


LAST_CHANGE = "SELECT change_id::text, tx_id::text, md5(row_data::text) FROM cdc.change_log"


def _check_last_change(conn: psycopg.Connection, last_change: list[str] | None, low_tx: str) -> None:
    """The newest change already landed must still be there, unaltered.

    A database restored to an earlier moment hands out the same change ids again, and Silver would take
    the new changes for old ones. The row may only be gone if the log was trimmed, oldest rows first.
    A newer change from a transaction the last batch had already passed would never be read either.
    """
    if not last_change:
        return
    passed = "SELECT EXISTS (SELECT 1 FROM cdc.change_log WHERE change_id > %s AND tx_id < %s::xid8)"
    if conn.execute(passed, (last_change[0], low_tx)).fetchone()[0]:
        raise SourceReplaced(f"there are changes after {last_change[0]} from before transaction {low_tx}. {REPLACED}")
    found = conn.execute(f"{LAST_CHANGE} WHERE change_id = %s", (last_change[0],)).fetchone()
    if found is None:
        older = "SELECT EXISTS (SELECT 1 FROM cdc.change_log WHERE change_id < %s)"
        if not conn.execute(older, (last_change[0],)).fetchone()[0]:
            return
    elif list(found) == last_change:
        return
    raise SourceReplaced(f"change {last_change[0]}, already landed, is missing from the source or differs. {REPLACED}")


def _shop(
    writer: "_BatchWriter", dsn: str, low_tx: str, last_change: list[str] | None
) -> tuple[str, list[str] | None, dict]:
    with psycopg.connect(dsn) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        # Every transaction below this id has finished, so the window can never gain a row.
        high_tx = conn.execute("SELECT pg_snapshot_xmin(pg_current_snapshot())::text").fetchone()[0]
        _check_window(low_tx, high_tx)
        _check_last_change(conn, last_change, low_tx)
        for table in SHOP_TABLES:
            with conn.cursor(name=f"read_{table}") as cursor:
                cursor.itersize = 20_000
                cursor.execute(
                    "SELECT change_id, op, to_char(changed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US'),"
                    " row_data::text, md5(row_data::text) FROM cdc.change_log"
                    " WHERE tx_id >= %s::xid8 AND tx_id < %s::xid8 AND table_name = %s ORDER BY change_id",
                    (low_tx, high_tx, table),
                )
                while rows := cursor.fetchmany(ROWS_PER_FILE):
                    writer.write(table, rows)
        # With the table's name: a bare change_id means the selected text here, where 999 comes after 1000.
        newest = conn.execute(
            f"{LAST_CHANGE} WHERE tx_id < %s::xid8 ORDER BY change_log.change_id DESC LIMIT 1", (high_tx,)
        ).fetchone()
        return high_tx, list(newest) if newest else last_change, _source_totals(conn, high_tx)


def _source_totals(conn: psycopg.Connection, high_tx: str) -> dict:
    """What the source looked like in the same snapshot, for the reconciliation tests.

    If a transaction inside the snapshot is outside the window (someone held a transaction open),
    the live tables are ahead of the batch and the totals cannot be compared.
    """
    ahead = conn.execute("SELECT EXISTS (SELECT 1 FROM cdc.change_log WHERE tx_id >= %s::xid8)", (high_tx,)).fetchone()[
        0
    ]
    metrics = [
        [f"rows_{t}", "all", str(conn.execute(f"SELECT count(*) FROM shop.{t}").fetchone()[0])] for t in SHOP_TABLES
    ]
    key_hash = conn.execute(
        "SELECT COALESCE(SUM((order_item_id % 1000003) * (order_item_id % 1000003)), 0) FROM shop.order_items"
    ).fetchone()[0]
    metrics.append(["key_hash_order_items", "all", str(key_hash)])
    item_value = conn.execute(
        "SELECT COALESCE(SUM(quantity * NULLIF(unit_price, 'NaN')), 0) FROM shop.order_items"
    ).fetchone()[0]
    metrics.append(["item_value", "all", str(item_value)])
    metrics += [
        ["orders_by_status", status, str(count)]
        for status, count in conn.execute(
            "SELECT CASE WHEN status IN ('placed', 'delivered', 'cancelled') THEN status ELSE 'other' END, count(*)"
            " FROM shop.orders GROUP BY 1 ORDER BY 1"
        )
    ]
    metrics += [
        ["daily_amount", str(day), str(amount)]
        for day, amount in conn.execute(
            # The day as text: Python has no date for 'infinity' or the year 20255, and one such order
            # would stop every extraction. NaN counts as 0, as it does in the lakehouse.
            # Days no shop has are one group, because Postgres and the lakehouse write them differently.
            "SELECT CASE WHEN order_ts >= '2010-01-01Z' AND order_ts < '2100-01-01Z'"
            " THEN (order_ts AT TIME ZONE 'UTC')::date::text ELSE 'other' END, SUM(COALESCE(NULLIF(amount, 'NaN'), 0))"
            " FROM shop.orders GROUP BY 1 ORDER BY 1"
        )
    ]
    return {"consistent": not ahead, "metrics": metrics}


def _get_json(client: httpx.Client, url: str, params: dict) -> dict:
    for attempt in range(4):
        try:
            response = client.get(url, params=params)
            response.raise_for_status()
            return response.json()
        except (httpx.TransportError, httpx.HTTPStatusError) as error:
            status = error.response.status_code if isinstance(error, httpx.HTTPStatusError) else 500
            if (status < 500 and status not in (408, 429)) or attempt == 3:
                raise
            asked = error.response.headers.get("Retry-After", "") if status == 429 else ""
            time.sleep(min(int(asked), LONGEST_WAIT) if asked.isdecimal() else 0.5 * 2**attempt)
    raise AssertionError("unreachable")


def _partner_start(start: dict) -> int:
    """Manifests written before `partner_from` held the highest id instead."""
    return start["partner_from"] if "partner_from" in start else max(0, start["partner_after"] - PARTNER_OVERLAP)


def _partner(writer: "_BatchWriter", after: int) -> int:
    """Land every event after `after` and return where the next run starts: before the newest 100 events.

    The overlap counts events, not ids. With ids, one absurdly high id would hide all that follow it.
    """
    cursor, newest = after, []
    with httpx.Client(timeout=20) as client:
        while True:
            page = _get_json(client, f"{env('PARTNER_URL')}/v1/returns", {"after": cursor, "limit": PARTNER_PAGE})
            records = page["data"]
            if not isinstance(records, list):
                raise ValueError(f"the partner sent {type(records).__name__} where a list of returns belongs")
            if not records:
                break
            events = [(_event_id(record), record) for record in records]
            last = max(event_id for event_id, _ in events)
            if last <= cursor:
                raise ValueError(f"the partner was asked for events after {cursor} and sent none")
            writer.write_api("returns", events)
            cursor = last
            newest = sorted({*newest, *(event_id for event_id, _ in events)})[-PARTNER_OVERLAP - 1 :]
            if not page["has_more"]:
                break
    return newest[0] if len(newest) > PARTNER_OVERLAP else after


def _event_id(record: dict) -> int:
    value = record["event_id"]
    if type(value) is not int or not 0 <= value <= MAX_EVENT_ID:  # bool is an int, so not isinstance
        raise ValueError(f"event_id {str(value)[:50]!r} is not a whole number that fits BIGINT")
    return value


def _fx(writer: "_BatchWriter", start: str, number: int) -> str:
    if env("FX_SOURCE", "live") == "fixture":
        body = json.loads((ROOT / "tests/fixtures/fx_rates.json").read_text(encoding="utf-8"))
    else:
        with httpx.Client(timeout=30, follow_redirects=True) as client:
            url = f"https://api.frankfurter.dev/v1/{start}..{datetime.now(UTC).date()}"
            body = _get_json(client, url, {"base": "EUR", "symbols": "INR,USD"})
    records = [
        (number, {"rate_date": day, "base": "EUR", "currency": currency, "rate": rate})
        for day, rates in sorted(body["rates"].items())
        if day >= start
        for currency, rate in sorted(rates.items())
    ]
    if not records:
        if (datetime.now(UTC).date() - date.fromisoformat(start)).days < FX_OVERLAP_DAYS:
            return start
        raise ValueError(f"no exchange rates since {start}, although a week always has a working day")
    latest = max(date.fromisoformat(payload["rate_date"]) for _, payload in records)
    if latest > datetime.now(UTC).date() + timedelta(days=1):
        raise ValueError(f"an exchange rate is dated {latest}, which is in the future")
    writer.write_api("fx_rates", records)
    return max(start, (latest - timedelta(days=FX_OVERLAP_DAYS)).isoformat())


class _BatchWriter:
    def __init__(self, landing: Landing, batch: str, extracted_at: datetime, still_alone: Callable = lambda: None):
        self.landing, self.batch, self.still_alone = landing, batch, still_alone
        self.extracted_at = extracted_at.isoformat(sep=" ")
        self.contracts = load_contracts()
        self.files: list[dict] = []
        self._rows = Counter()
        self._fields: dict[str, Counter] = {}

    def write(self, table: str, rows: list[tuple]) -> None:
        """Rows are (sequence_no, op, changed_at, payload_text, payload_hash)."""
        first = self._rows[table] + 1
        self._rows[table] += len(rows)
        columns = [list(range(first, first + len(rows))), *map(list, zip(*rows, strict=True))]
        contract = self.contracts[table]
        if contract.format == "parquet":
            buffer = io.BytesIO()
            pq.write_table(pa.table(columns, schema=SCHEMA), buffer, compression="zstd")
            data = buffer.getvalue()
        else:
            names = SCHEMA.names
            lines = []
            for values in zip(*columns, strict=True):
                record = dict(zip(names, values, strict=True))
                record["payload"] = json.loads(record["payload"])
                lines.append(json.dumps(record, ensure_ascii=False))
            data = ("\n".join(lines) + "\n").encode()
        part = sum(f["table"] == table for f in self.files)
        path = f"batches/{self.batch}/{table}/part-{part:04d}.{contract.format}"
        self.still_alone()  # also keeps the lock's connection from looking idle during a long extraction
        self.landing.put(path, data)
        self.files.append(
            {
                "source": contract.source,
                "table": table,
                "path": path,
                "format": contract.format,
                "rows": len(rows),
                "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
        sample = rows if contract.format == "jsonl" else rows[:1]
        seen = self._fields.setdefault(table, Counter())
        for row in sample:
            seen.update(json.loads(row[3]).keys())

    def write_api(self, table: str, records: list[tuple[int, dict]]) -> None:
        rows = []
        for sequence_no, payload in records:
            # NaN is not JSON and no warehouse can read it. Half a surrogate pair cannot be stored as UTF-8.
            text = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False)
            text = text.encode("utf-8", "replace").decode()
            rows.append((sequence_no, "U", self.extracted_at, text, hashlib.md5(text.encode()).hexdigest()))
        self.write(table, rows)

    def discard(self, source: str) -> None:
        """Forget a failed source's files. They stay in storage but no manifest names them."""
        self.files = [f for f in self.files if f["source"] != source]

    def drift(self) -> list[dict]:
        """Fields that differ from the contract. Informational: the rules decide what is rejected."""
        found = []
        for table in {f["table"] for f in self.files}:
            contract, seen = self.contracts[table], set(self._fields[table])
            unexpected = sorted(seen - contract.known_fields - {"base"})
            missing = sorted(c.name for c in contract.columns.values() if not seen.intersection((c.name, *c.aliases)))
            if unexpected or missing:
                found.append({"table": table, "unexpected": unexpected, "missing": missing})
        return found
