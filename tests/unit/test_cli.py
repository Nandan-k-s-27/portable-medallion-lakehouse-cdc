"""The commands as a scheduler sees them: exit codes, what is written, and what is said when it goes wrong."""

import subprocess
import sys

import pytest

from medallion import cli, extractor, landing, pipeline, platforms
from medallion.checks import Result

from .conftest import Lake, customer, item, order, product

T0 = "2025-03-10 12:00:00"
FX = {"2025-03-07": {"INR": 100.0, "USD": 1.25}}


@pytest.fixture
def home(tmp_path, monkeypatch):
    """A lakehouse file and a local landing zone with one batch in it."""
    for module in (cli, landing, pipeline, platforms):
        monkeypatch.setattr(module, "DATA", tmp_path)
    monkeypatch.setenv("LANDING", "local")
    lake = Lake(None, tmp_path)
    lake.land(
        ("products", "I", T0, product(1)),
        ("customers", "I", T0, customer(1)),
        ("orders", "I", T0, order(1)),
        ("order_items", "I", T0, item(1)),
        fx=FX,
    )
    return lake


def checks_say(monkeypatch, *severities):
    results = [Result("group", f"broken_{s}", "fail", 1, s) for s in severities]
    monkeypatch.setattr(cli, "run_checks", lambda _: [Result("group", "fine", "pass", 0, "gate"), *results])


def extraction(monkeypatch, home, **status):
    sources = {n: {"status": status.get(n, "ok"), "rows": 1, "error": "HTTP 500"} for n in ("shop", "partner", "fx")}
    manifest = {"batch_id": "b000001", "sources": sources, "drift": []}
    monkeypatch.setattr(cli, "extract", lambda _: manifest)


@pytest.mark.parametrize(
    "failing, partner, code, answers",
    [
        ([], "ok", 0, True),
        (["warn"], "ok", 0, True),
        (["alert"], "ok", cli.DEGRADED, True),
        ([], "failed", cli.DEGRADED, True),
        (["gate"], "ok", cli.CHECKS_FAILED, False),
        (["gate", "alert"], "failed", cli.CHECKS_FAILED, False),
    ],
)
def test_run_tells_the_scheduler_what_happened(home, monkeypatch, capsys, failing, partner, code, answers):
    extraction(monkeypatch, home, partner=partner)
    checks_say(monkeypatch, *failing)
    assert cli.main(["run"]) == code
    assert (home.folder / "answers/duckdb/q1_revenue_by_month_city.csv").exists() is answers
    assert ("answers were not written" in capsys.readouterr().out) is not answers


def test_a_failed_extraction_is_visible_in_status(home, monkeypatch, capsys):
    assert cli.main(["load"]) == 0

    def broken(_):
        raise extractor.SourceReplaced("the source was restored")

    monkeypatch.setattr(cli, "extract", broken)
    assert cli.main(["run"]) == cli.ERROR
    capsys.readouterr()
    assert cli.main(["status"]) == 0
    assert "the source was restored" in capsys.readouterr().out


def test_run_looks_at_the_landing_zone_before_it_extracts_into_it(home, monkeypatch, capsys):
    cli.main(["load"])
    monkeypatch.setattr(cli, "extract", lambda _: pytest.fail("a wrong bucket must not receive a batch"))
    home.landing.delete("batches/b000001/manifest.json")
    assert cli.main(["run"]) == cli.ERROR
    capsys.readouterr()
    cli.main(["status"])
    assert "LandingReplaced" in capsys.readouterr().out


def test_an_outdated_layout_is_visible_in_status(home, capsys):
    cli.main(["load"])
    with platforms.DuckDBPlatform() as platform:
        platform.execute("UPDATE ops.layout SET fingerprint = 'older'")
    assert cli.main(["run"]) == cli.ERROR
    capsys.readouterr()
    cli.main(["status"])
    assert "LayoutChanged" in capsys.readouterr().out


def test_answers_are_not_written_from_numbers_that_failed(home, monkeypatch, capsys):
    cli.main(["load"])
    checks_say(monkeypatch, "gate")
    assert cli.main(["answers"]) == cli.CHECKS_FAILED
    assert not (home.folder / "answers").exists()


def test_a_damaged_file_is_not_a_busy_one(home, monkeypatch):
    folder = home.folder / "blockchain"
    folder.mkdir()
    (folder / "lakehouse.duckdb").write_bytes(b"this is not a database" * 500)
    monkeypatch.setattr(platforms, "DATA", folder)
    assert cli.main(["status"]) == cli.ERROR


def test_an_extractor_that_is_already_running_has_its_own_code(home, monkeypatch):
    def busy(_):
        raise extractor.AlreadyRunning("another extractor holds the lock")

    monkeypatch.setattr(cli, "extract", busy)
    assert cli.main(["extract"]) == cli.main(["run"]) == cli.BUSY


def test_reading_while_a_load_runs_says_so(home, capsys, caplog):
    cli.main(["load"])
    hold = "import duckdb, sys; c = duckdb.connect(sys.argv[1]); print('open', flush=True); sys.stdin.read()"
    holder = subprocess.Popen(
        [sys.executable, "-c", hold, str(home.folder / "lakehouse.duckdb")],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    )
    try:
        assert holder.stdout.readline().strip() == b"open"
        assert cli.main(["status"]) == cli.main(["load"]) == cli.BUSY
        assert "in use" in caplog.text
    finally:
        holder.communicate()


def test_reading_commands_change_nothing(home, monkeypatch, capsys):
    cli.main(["load"])
    monkeypatch.setattr(pipeline, "init", lambda *_: pytest.fail("a reading command must not create anything"))
    assert cli.main(["status"]) == cli.main(["history", "1"]) == 0
    assert cli.main(["answers"]) == cli.DEGRADED  # written, though this batch is long out of date
    assert (home.folder / "answers/duckdb").exists()
    assert "Pune" in capsys.readouterr().out


@pytest.mark.parametrize("command", ["status", "check", "answers"])
def test_reading_before_the_first_load_is_explained(home, command):
    with pytest.raises(SystemExit, match="Nothing is loaded"):
        cli.main([command])
    assert not (home.folder / "answers").exists()


def test_replaying_a_batch_that_does_not_exist_is_explained(home):
    with pytest.raises(SystemExit, match="b000009"):
        cli.main(["load", "--replay", "b000009"])


def test_replay_and_rebuild_exclude_each_other(home):
    with pytest.raises(SystemExit) as stop:
        cli.main(["load", "--replay", "b000001", "--rebuild"])
    assert stop.value.code == 2


def test_rebuild_repairs_a_lakehouse_of_another_version(home):
    cli.main(["load"])
    with platforms.DuckDBPlatform() as platform:
        platform.execute("UPDATE ops.layout SET fingerprint = 'older'")
    assert cli.main(["load"]) == cli.ERROR
    assert cli.main(["load", "--rebuild"]) == 0
    assert cli.main(["load"]) == 0
