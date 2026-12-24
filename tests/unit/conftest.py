"""A miniature lakehouse per test. Every test that asks for `lake` runs on DuckDB and again on
the Snowflake adapter, whose SQL runs in fakesnow, a local emulator (not on Snowflake itself)."""

import hashlib
import importlib
import json
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from medallion import pipeline
from medallion.contracts import load_contracts
from medallion.extractor import SCHEMA, _BatchWriter
from medallion.landing import LocalLanding, batch_id
from medallion.platforms import SCHEMAS, SQL, DuckDBPlatform, SnowflakePlatform

GOLD = ["dim_customer", "dim_product", "fact_sales"]


class EmulatedSnowflake(SnowflakePlatform):
    """fakesnow cannot read fields out of a JSON file in COPY, so the API files go in as Parquet."""

    def load_file(self, table, batch, entry, local, loaded_at):
        if entry["format"] == "jsonl":
            records = [json.loads(line) for line in local.read_text(encoding="utf-8").splitlines()]
            for record in records:
                record["payload"] = json.dumps(record["payload"])
            local = local.with_suffix(".parquet")
            pq.write_table(pa.Table.from_pylist(records, schema=SCHEMA), local)
            entry = {**entry, "format": "parquet"}
        super().load_file(table, batch, entry, local, loaded_at)


def _stage_files(real):
    """fakesnow 0.14.2 rejects COPY ... FILES from its own stage folder unless the path starts with
    something like a URL scheme. "C:" passes for one on Windows; "/tmp/..." on Linux does not."""
    from fakesnow.transforms import stage

    def source_urls(source: str, files: list[str]) -> list[str]:
        return [source + file for file in files] if stage.is_internal(source) else real(source, files)

    return source_urls


class Lake:
    def __init__(self, platform, folder: Path):
        self.platform, self.folder = platform, folder
        self.landing = LocalLanding(folder / "landing")
        self.contracts = load_contracts()
        self.number = 0
        self.change_id = 0

    def empty(self) -> None:
        """Back to a freshly created lakehouse. dim_date and the layout are fixed, so they stay."""
        tables = self.platform.execute(
            "SELECT table_schema, table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE'"
        )
        for schema, table in tables:
            if schema.lower() in SCHEMAS and table.lower() not in ("dim_date", "layout"):
                self.platform.execute(f"DELETE FROM {schema}.{table}")
        self.platform.script(SQL / "gold/02_unknown_members.sql")

    # --- building batches ------------------------------------------------------------------

    def land(self, *changes: tuple, number=None, fx: dict | None = None, extracted_at="2026-01-01 00:00:00") -> str:
        """Land one batch. A change is (table, op, changed_at, payload[, sequence_no])."""
        self.number = number or self.number + 1
        batch = batch_id(self.number)
        writer = _BatchWriter(self.landing, batch, datetime(2026, 1, 1))
        rows: dict[str, list] = {}
        for table, op, changed_at, payload, *sequence in changes:
            self.change_id += 1
            text = json.dumps(payload)
            digest = hashlib.md5(text.encode()).hexdigest()
            rows.setdefault(table, []).append(
                (sequence[0] if sequence else self.change_id, op, changed_at, text, digest)
            )
        for table, batch_rows in rows.items():
            writer.write(table, batch_rows)
        if fx:
            writer.write_api(
                "fx_rates",
                [
                    (self.number, {"rate_date": day, "currency": currency, "rate": rate})
                    for day, rates in fx.items()
                    for currency, rate in rates.items()
                ],
            )
        manifest = {
            "batch_id": batch,
            "batch_no": self.number,
            "extracted_at": extracted_at,
            "sources": {s: {"status": "ok", "rows": 0} for s in ("shop", "partner", "fx")},
            "files": writer.files,
            "source_totals": {"consistent": False, "metrics": [["rows_orders", "all", "0"]]},
        }
        self.landing.put(f"batches/{batch}/manifest.json", json.dumps(manifest).encode())
        return batch

    def load(self, *batches: str, contracts=None) -> dict:
        for batch in batches:
            result = pipeline.load(
                self.platform, self.landing, batch, contracts or self.contracts, self.folder / "cache"
            )
        return result

    def add(self, *changes: tuple, **kwargs) -> dict:
        return self.load(self.land(*changes, **kwargs))

    # --- looking at the result -------------------------------------------------------------

    def rows(self, sql: str) -> list[tuple]:
        return [tuple(r) for r in self.platform.execute(sql)]

    def gold(self) -> dict[str, list]:
        return {t: sorted(map(repr, self.rows(f"SELECT * FROM gold.{t}"))) for t in GOLD}

    def rejects(self, only_open: bool = False) -> list[tuple]:
        where = "WHERE resolved_at IS NULL" if only_open else ""
        return self.rows(f"SELECT source_table, failed_rules FROM quarantine.rejected_rows {where} ORDER BY 1, 2")


@pytest.fixture(scope="session")
def emulator():
    """One emulated account per test process: creating the tables costs seconds, emptying them does not."""
    import fakesnow
    import snowflake.connector

    copy_into = importlib.import_module("fakesnow.copy_into")
    with patch.object(copy_into, "_source_urls", _stage_files(copy_into._source_urls)), fakesnow.patch():
        platform = EmulatedSnowflake(snowflake.connector.connect(database="MEDALLION", schema="PUBLIC"))
        platform.execute("CREATE SCHEMA ops")
        platform.execute("CREATE STAGE ops.landing")
        pipeline.init(platform)
        yield platform


@pytest.fixture(params=["duckdb", "snowflake-emulated"])
def lake(request, tmp_path):
    if request.param == "duckdb":
        platform = DuckDBPlatform(":memory:")
        platform.execute("SET threads = 1")  # tests run in parallel processes
        pipeline.init(platform)
        yield Lake(platform, tmp_path)
        platform.close()
    else:
        lake = Lake(request.getfixturevalue("emulator"), tmp_path)
        lake.empty()
        yield lake


def customer(i=1, city="Pune", segment="Consumer", **extra) -> dict:
    return {"customer_id": i, "full_name": f"Customer {i}", "email": f"c{i}@example.com", "phone": "0",
            "city": city, "segment": segment, "created_at": "2025-01-01T00:00:00+00:00",
            "updated_at": "2025-01-01T00:00:00+00:00", **extra}  # fmt: skip


def product(i=1, **extra) -> dict:
    return {"product_id": i, "sku": f"S{i}", "name": f"Item {i}", "category": "Home", "list_price": 100.0,
            "is_active": True, "updated_at": "2025-01-01T00:00:00+00:00", **extra}  # fmt: skip


def order(i=1, customer_id=1, ts="2025-03-10T10:00:00+00:00", **extra) -> dict:
    return {"order_id": i, "customer_id": customer_id, "order_ts": ts, "status": "delivered",
            "currency": "INR", "amount": 200.0, "updated_at": ts, **extra}  # fmt: skip


def item(i=1, order_id=1, product_id=1, **extra) -> dict:
    return {"order_item_id": i, "order_id": order_id, "product_id": product_id, "quantity": 2,
            "unit_price": 100.0, "unit_cost": 60.0, "updated_at": "2025-03-10T10:00:00+00:00", **extra}  # fmt: skip


def returned(i=1, order_item_id=1, **extra) -> dict:
    return {"event_id": i, "return_id": i, "order_item_id": order_item_id, "quantity": 1, "reason": "size",
            "returned_at": "2025-03-20T10:00:00+00:00", **extra}  # fmt: skip
