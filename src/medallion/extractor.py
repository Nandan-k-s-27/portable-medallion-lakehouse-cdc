"""Reads Postgres changes, partner returns and exchange rates into one landed batch.

Three rules keep it correct when it is killed, rerun or raced:

1. Read only the closed transaction window [low_tx, high_tx). Ids are handed out before commit, so
   "id above the last one" loses the rows of any transaction that commits late.
2. The manifest is written last and carries the starting point of the next batch. There is no
   separate watermark to fall out of step with the files.
3. One extractor at a time, enforced by a Postgres advisory lock.
"""

import hashlib
import io
import json
import logging
import time
from collections import Counter
from datetime import UTC, date, datetime, timedelta

import httpx
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from .config import ROOT, env, pg_dsn
from .contracts import load_contracts
from .landing import Landing, batch_id

log = logging.getLogger(__name__)

ROWS_PER_FILE = 200_000
PARTNER_PAGE = 5_000
PARTNER_OVERLAP = 100  # re-read: the partner does not promise that ids become visible in order
FX_OVERLAP_DAYS = 7  # re-read: published rates are occasionally corrected
LOCK_ID = 72_014_001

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


def extract(landing: Landing, dsn: str | None = None) -> dict:
    """Land one batch and return its manifest."""
    with psycopg.connect(dsn or pg_dsn(), autocommit=True) as lock:
        if not lock.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_ID,)).fetchone()[0]:
            raise AlreadyRunning("another extractor holds the lock")
        return _extract(landing, dsn or pg_dsn())


def _extract(landing: Landing, dsn: str) -> dict:
    published = landing.batches()
    previous = landing.manifest(published[-1]) if published else None
    start = previous["next"] if previous else {"low_tx": "0", "partner_after": 0, "fx_from": env("FX_START")}
    number = previous["batch_no"] + 1 if previous else 1
    batch = batch_id(number)

    for leftover in landing.keys(f"batches/{batch}/"):
        log.warning("removing %s, left by a run that did not finish", leftover)
        landing.delete(leftover)

    extracted_at = datetime.now(UTC).replace(tzinfo=None)
    writer = _BatchWriter(landing, batch, extracted_at)
    following = dict(start)
    sources = {}

    high_tx, totals = _shop(writer, dsn, start["low_tx"])
    following["low_tx"] = high_tx
    sources["shop"] = {"status": "ok"}

    # An outside API being down must not stop the retailer's own data. Its cursor stays put.
    for name, field, read in [
        ("partner", "partner_after", lambda: _partner(writer, start["partner_after"])),
        ("fx", "fx_from", lambda: _fx(writer, start["fx_from"], number)),
    ]:
        try:
            following[field] = read()
            sources[name] = {"status": "ok"}
        except (httpx.HTTPError, KeyError, ValueError, TypeError) as error:
            log.error("source %s failed: %s", name, error)
            sources[name] = {"status": "failed", "error": f"{type(error).__name__}: {error}"[:500]}
            writer.discard(name)

    for name, info in sources.items():
        info["rows"] = sum(f["rows"] for f in writer.files if f["source"] == name)

    manifest = {
        "batch_id": batch,
        "batch_no": number,
        "extracted_at": extracted_at.isoformat(sep=" "),
        "window": {"low_tx": start["low_tx"], "high_tx": high_tx},
        "next": following,
        "sources": sources,
        "files": writer.files,
        "drift": writer.drift(),
        "source_totals": totals,
    }
    landing.put(f"batches/{batch}/manifest.json", json.dumps(manifest, indent=1).encode())
    return manifest


def _shop(writer: "_BatchWriter", dsn: str, low_tx: str) -> tuple[str, dict]:
    with psycopg.connect(dsn) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        # Every transaction below this id has finished, so the window can never gain a row.
        high_tx = conn.execute("SELECT pg_snapshot_xmin(pg_current_snapshot())::text").fetchone()[0]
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
        return high_tx, _source_totals(conn, high_tx)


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
    metrics += [
        ["daily_amount", str(day), str(amount)]
        for day, amount in conn.execute(
            "SELECT (order_ts AT TIME ZONE 'UTC')::date, SUM(COALESCE(amount, 0)) FROM shop.orders"
            " GROUP BY 1 ORDER BY 1"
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
            permanent = isinstance(error, httpx.HTTPStatusError) and error.response.status_code < 500
            if permanent or attempt == 3:
                raise
            time.sleep(0.5 * 2**attempt)
    raise AssertionError("unreachable")


def _partner(writer: "_BatchWriter", after: int) -> int:
    cursor, highest = max(0, after - PARTNER_OVERLAP), after
    with httpx.Client(timeout=20) as client:
        while True:
            page = _get_json(client, f"{env('PARTNER_URL')}/v1/returns", {"after": cursor, "limit": PARTNER_PAGE})
            records = page["data"]
            if records:
                writer.write_api("returns", [(r["event_id"], r) for r in records])
                cursor = max(r["event_id"] for r in records)
                highest = max(highest, cursor)
            if not records or not page["has_more"]:
                return highest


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
        return start
    writer.write_api("fx_rates", records)
    latest = date.fromisoformat(records[-1][1]["rate_date"])
    return max(start, (latest - timedelta(days=FX_OVERLAP_DAYS)).isoformat())


class _BatchWriter:
    def __init__(self, landing: Landing, batch: str, extracted_at: datetime):
        self.landing, self.batch = landing, batch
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
            text = json.dumps(payload, ensure_ascii=False, sort_keys=True)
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
