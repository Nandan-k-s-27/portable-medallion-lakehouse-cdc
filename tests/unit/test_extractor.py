"""The two outside APIs may answer with anything. Whatever they send, the shop's data must land, the
extractor must finish, and the cursor of a source that failed must stay where it was."""

import json

import duckdb
import httpx
import pytest

from medallion import extractor
from medallion.landing import LocalLanding

RATES = {"rates": {"2025-06-02": {"INR": 97.5, "USD": 1.14}}}
EMPTY = {"data": [], "has_more": False}


def event(i, **extra) -> dict:
    return {"event_id": i, "return_id": 1, "order_item_id": 1, "quantity": 1, "reason": "size",
            "returned_at": "2025-06-02T00:00:00+00:00", **extra}  # fmt: skip


@pytest.fixture
def run(tmp_path, monkeypatch):
    """Extract one batch with a quiet shop and the given API answers."""
    monkeypatch.setenv("PARTNER_URL", "http://partner.test")
    monkeypatch.setenv("FX_SOURCE", "live")
    monkeypatch.setenv("FX_START", "2025-05-20")
    monkeypatch.setattr(extractor, "_shop", lambda *_: ("10", None, {"consistent": True, "metrics": []}))
    monkeypatch.setattr(extractor.time, "sleep", lambda _: None)
    calls = []

    def extract(partner=EMPTY, fx=RATES, **options):
        def answer(client, url, params):
            calls.append(params)
            assert len(calls) < 20, "the extractor does not stop asking"
            body = partner if url.startswith("http://partner.test") else fx
            return body(params) if callable(body) else body

        monkeypatch.setattr(extractor, "_get_json", answer)
        return extractor._extract(LocalLanding(tmp_path), "no database", **options)

    return extract


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param({"data": [event(500)], "has_more": True}, id="the same page for ever"),
        pytest.param({"data": None, "has_more": False}, id="no list"),
        pytest.param([], id="not an object"),
        pytest.param({"data": ["x"], "has_more": False}, id="records that are not objects"),
        pytest.param({"data": [event(2**63)], "has_more": False}, id="id above BIGINT"),
        pytest.param({"data": [event(11.5)], "has_more": False}, id="fractional id"),
        pytest.param({"data": [event("7")], "has_more": False}, id="text id"),
        pytest.param({"data": [event(True)], "has_more": False}, id="boolean id"),
        pytest.param({"data": [event(1, quantity=float("nan"))], "has_more": False}, id="NaN is not JSON"),
    ],
)
def test_a_senseless_partner_answer_fails_only_the_partner(run, answer):
    manifest = run(partner=answer)
    assert manifest["sources"]["partner"]["status"] == "failed"
    assert manifest["next"]["partner_from"] == 0
    assert [manifest["sources"][s]["status"] for s in ("shop", "fx")] == ["ok", "ok"]
    assert {f["source"] for f in manifest["files"]} == {"fx"}


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param({"rates": None}, id="null"),
        pytest.param({"rates": []}, id="list"),
        pytest.param({"rates": {}}, id="no rates at all"),
        pytest.param({"rates": {"2025-06-02": None}}, id="null day"),
        pytest.param({"rates": {"soon": {"INR": 97.5}}}, id="not a date"),
        pytest.param({"rates": {"2999-01-01": {"INR": 97.5}}}, id="date in the future"),
    ],
)
def test_a_senseless_rates_answer_fails_only_the_rates(run, answer):
    manifest = run(fx=answer)
    assert manifest["sources"]["fx"]["status"] == "failed"
    assert manifest["next"]["fx_from"] == "2025-05-20"
    assert [manifest["sources"][s]["status"] for s in ("shop", "partner")] == ["ok", "ok"]


def test_moving_fx_start_back_fetches_the_older_rates(run, monkeypatch):
    asked = []

    def rates(_):
        return RATES

    monkeypatch.setattr(extractor, "_fx", lambda _w, start, _n: asked.append(start) or "2025-05-30")
    run(fx=rates), run(fx=rates)
    monkeypatch.setenv("FX_START", "2024-01-01")
    run(fx=rates), run(fx=rates)
    monkeypatch.setenv("FX_START", "2025-01-01")
    run(fx=rates)
    assert asked == ["2025-05-20", "2025-05-30", "2024-01-01", "2025-05-30", "2025-05-30"]


def test_an_old_manifest_does_not_know_how_far_the_rates_go_back(run, monkeypatch, tmp_path):
    asked, landed = [], LocalLanding(tmp_path)
    monkeypatch.setattr(extractor, "_fx", lambda _w, start, _n: asked.append(start) or "2025-05-30")
    run()
    manifest = landed.manifest("b000001")
    del manifest["next"]["fx_start"]
    landed.put("batches/b000001/manifest.json", json.dumps(manifest).encode())
    run(), run()
    assert asked == ["2025-05-20", "2025-05-20", "2025-05-30"]


def test_pages_are_followed_to_the_end(run):
    pages = {0: ([event(1), event(2)], True), 2: ([event(3)], False)}
    manifest = run(partner=lambda p: dict(zip(("data", "has_more"), pages[p["after"]], strict=True)))
    assert manifest["sources"]["partner"] == {"status": "ok", "rows": 3}


def test_one_absurd_id_does_not_hide_the_events_after_it(run):
    """Events are re-read by count, not by distance, so an outlier cannot push the cursor past the rest."""
    log, asked = [*range(1, 301), 9 * 10**17], []

    def page(params):
        asked.append(params["after"])
        return {"data": [event(i) for i in sorted(log) if i > params["after"]], "has_more": False}

    first = run(partner=page)
    log += range(301, 351)
    second = run(partner=page)
    assert first["next"]["partner_from"] == 201  # the 100 newest are 202 to 300 and the outlier
    assert second["sources"]["partner"] == {"status": "ok", "rows": 150}
    assert asked == [0, 201] and second["next"]["partner_from"] == 251


def test_a_manifest_from_before_the_cursor_was_renamed_still_works():
    assert extractor._partner_start({"partner_after": 250}) == 150
    assert extractor._partner_start({"partner_after": 20}) == 0
    assert extractor._partner_start({"partner_from": 77}) == 77


def test_a_window_that_stands_still_reports_since_when():
    before = {"extracted_at": "2026-01-01 00:00:00", "next": {"low_tx": "50"}}
    held = extractor._held_since(before, "50", ahead=True)
    assert held == "2026-01-01 00:00:00"
    assert extractor._held_since({**before, "held_since": "2025-12-30 00:00:00"}, "50", ahead=True).startswith(
        "2025-12-30"
    )
    assert extractor._held_since(before, "50", ahead=False) is None  # a quiet shop, nothing is waiting
    assert extractor._held_since(before, "51", ahead=True) is None  # it moves, so it is only busy
    assert extractor._held_since(None, "50", ahead=True) is None


def test_half_a_character_does_not_stop_the_partner(run):
    manifest = run(partner={"data": [event(1, reason="\ud800")], "has_more": False})
    assert manifest["sources"]["partner"] == {"status": "ok", "rows": 1}


def test_a_failed_source_does_not_leak_the_password_in_its_address(run):
    def refuse(_):
        request = httpx.Request("GET", "http://user:hunter2@partner.test/v1/returns?key=hunter2")
        httpx.Response(401, request=request).raise_for_status()

    error = run(partner=refuse)["sources"]["partner"]["error"]
    assert "401" in error and "partner.test" in error and "hunter2" not in error


def test_too_many_requests_is_retried(monkeypatch):
    waits, answers = [], [httpx.Response(429, headers={"Retry-After": "3"}), httpx.Response(200, json={"ok": 1})]
    monkeypatch.setattr(extractor.time, "sleep", waits.append)
    with httpx.Client(transport=httpx.MockTransport(lambda _: answers.pop(0))) as client:
        assert extractor._get_json(client, "http://partner.test", {}) == {"ok": 1}
    assert waits == [3]


class FakeLog:
    """cdc.change_log in DuckDB: enough of Postgres for the questions the extractor asks about it."""

    def __init__(self, *changes):
        self.db = duckdb.connect()
        self.db.execute("CREATE TYPE xid8 AS UBIGINT; CREATE SCHEMA cdc")
        self.db.execute("CREATE TABLE cdc.change_log (change_id BIGINT, tx_id UBIGINT, row_data VARCHAR)")
        for change in changes:
            self.db.execute("INSERT INTO cdc.change_log VALUES (?, ?, ?)", change)

    def execute(self, sql, params=()):
        return self.db.execute(sql.replace("%s", "?"), params)


def test_only_the_source_of_the_last_batch_is_read_on():
    """The last batch landed changes 1 and 2 and ended before transaction 1000."""
    log = [(1, 800, "a"), (2, 900, "b")]
    last = list(FakeLog(*log).execute(f"{extractor.LAST_CHANGE} WHERE change_id = 2").fetchone())

    def check(*changes, last_change=last):
        extractor._check_last_change(FakeLog(*changes), last_change, "1000")

    check(*log)
    check(*log, (3, 1000, "c"))
    check(*log, last_change=None)  # the first batch, or a manifest from before this was recorded
    check()  # trimmed
    check((3, 1001, "c"))  # trimmed, then used
    replaced = {
        "restored to before change 2": [log[0]],
        "change 2 was handed out again": [log[0], (2, 900, "other")],
        "same content, other transaction": [log[0], (2, 950, "b")],
        "restored after change 2, then used": [*log, (3, 960, "c")],  # below the window: it would never be read
    }
    for story, changes in replaced.items():
        with pytest.raises(extractor.SourceReplaced):
            check(*changes)
            pytest.fail(story)


def test_a_batch_is_not_published_when_the_lock_is_gone(run, tmp_path):
    def gone():
        raise ConnectionError("the lock connection broke")

    with pytest.raises(ConnectionError):
        run(still_alone=gone)
    assert LocalLanding(tmp_path).batches() == []


def test_an_address_that_cannot_be_read_is_not_quoted():
    with pytest.raises(httpx.InvalidURL) as broken:
        httpx.URL("http://user:hun/ter2@host")
    assert "hun" not in extractor._describe(broken.value)


def test_an_empty_last_page_needs_nothing_else(run):
    assert run(partner={"data": []})["sources"]["partner"] == {"status": "ok", "rows": 0}


def test_a_source_whose_transaction_ids_went_back_is_refused():
    extractor._check_window("1000", "1000")
    with pytest.raises(extractor.SourceReplaced, match="1000"):
        extractor._check_window("1000", "510")
