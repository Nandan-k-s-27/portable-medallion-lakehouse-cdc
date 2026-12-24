"""Each test gets its own Postgres database inside the Compose stack and its own landing folder,
so the tests never touch the data you are playing with.

Run them in one process and with nothing else writing to that Postgres: an open transaction in any database
of the cluster holds back the window of all of them."""

import sys
import threading
import time
import uuid

import psycopg
import pytest
import uvicorn

from medallion import pipeline
from medallion.config import ROOT, pg_dsn
from medallion.extractor import extract
from medallion.landing import LocalLanding
from medallion.platforms import DuckDBPlatform
from medallion.simulator import Simulator


class Stack:
    def __init__(self, dsn, landing, platform, folder, partner):
        self.dsn, self.landing, self.platform = dsn, landing, platform
        self.folder, self.partner = folder, partner

    def simulate(self, days: int, seed_first: bool = False) -> None:
        with Simulator(self.dsn) as simulator:
            if seed_first:
                simulator.seed("tiny", seed=7)
            simulator.run(days)

    def extract(self) -> dict:
        return extract(self.landing, self.dsn)

    def load(self, batch: str, **kwargs) -> dict:
        return pipeline.load(self.platform, self.landing, batch, cache=self.folder / "cache", **kwargs)

    def rows(self, sql: str) -> list[tuple]:
        return self.platform.execute(sql)

    def source(self, sql: str) -> list[tuple]:
        with psycopg.connect(self.dsn) as connection:
            return connection.execute(sql).fetchall()

    def gold(self) -> dict:
        return {
            table: sorted(map(repr, self.rows(f"SELECT * FROM gold.{table}")))
            for table in ("dim_customer", "dim_product", "fact_sales")
        }


@pytest.fixture
def database():
    name = f"test_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(pg_dsn(), autocommit=True) as admin:
        admin.execute(f"CREATE DATABASE {name}")
        try:
            with psycopg.connect(pg_dsn(name), autocommit=True) as connection:
                for script in sorted((ROOT / "source/sql").glob("*.sql")):
                    connection.execute(script.read_text(encoding="utf-8"))
            yield pg_dsn(name)
        finally:
            admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


@pytest.fixture
def partner(database, monkeypatch):
    """The real partner API code, served from this process against the test database."""
    monkeypatch.setenv("DATABASE_URL", database)
    monkeypatch.syspath_prepend(str(ROOT / "source/partner_api"))
    sys.modules.pop("app", None)
    import app as partner_app

    server = uvicorn.Server(uvicorn.Config(partner_app.app, host="127.0.0.1", port=0, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 20
    while not server.started:
        if time.monotonic() > deadline:
            raise RuntimeError("the partner API did not start")
        time.sleep(0.05)
    port = server.servers[0].sockets[0].getsockname()[1]
    monkeypatch.setenv("PARTNER_URL", f"http://127.0.0.1:{port}")
    yield partner_app
    server.should_exit = True
    thread.join(timeout=10)


@pytest.fixture
def stack(database, partner, tmp_path, monkeypatch):
    monkeypatch.setenv("FX_SOURCE", "fixture")
    platform = DuckDBPlatform(":memory:")
    platform.execute("SET threads = 2")
    pipeline.init(platform)
    yield Stack(database, LocalLanding(tmp_path / "landing"), platform, tmp_path, partner)
    platform.close()
