# One Lakehouse, Three Platforms: a CDC Medallion Architecture

A retailer keeps customers, products and orders in Postgres and gets returns from a partner whose API
changes shape without warning. This project captures every change, keeps bad rows out without losing
them, and answers five business questions that need correct history, such as *revenue by the city a
customer lived in when they ordered*.

The design is written once and moved between platforms:

| Platform | State |
|---|---|
| DuckDB (local reference) | Complete, tested end to end |
| Snowflake | Written. Its SQL passes the same tests on `fakesnow`, a local emulator. **Not yet run on a real account** |
| Databricks, Microsoft Fabric | Not started. See [porting notes](docs/porting-notes.md) |

## Architecture

```mermaid
flowchart LR
  subgraph laptop["Docker Compose"]
    PG[("Postgres 18<br/>shop + change log")]
    API["Partner API<br/>with a drift switch"]
    OBJ[("SeaweedFS<br/>landing zone")]
  end
  FX["Frankfurter<br/>exchange rates"]
  PG & API & FX --> EX["Extractor"] -->|"files, then a manifest"| OBJ
  OBJ --> BR
  subgraph platform["DuckDB or Snowflake, one transaction per batch"]
    BR["Bronze<br/>untouched payload"] --> SI["Silver<br/>typed, newest change wins"]
    BR --> QU["Quarantine<br/>row + failed rules"]
    SI --> GO["Gold<br/>fact_sales, SCD2 dim_customer"]
  end
  GO --> Q["Five answers"]
```

What makes it hold up:

- **No lost changes.** The extractor reads closed transaction windows. Reading "ids above the last one"
  loses any transaction that commits late; a test shows it happening.
- **Safe to kill, rerun and reorder.** A batch exists only once its manifest is written. Replaying,
  shuffling or rebuilding batches gives the same Gold, tested on random histories.
- **Rejected rows are accounted for.** Reconciliation with Postgres counts accepted *plus* quarantined
  rows, so "it balances" cannot hide a loss.
- **Wrong answers are not published.** 51 data tests follow the rows from Postgres to Gold. If one that
  guards the numbers fails, `medallion run` writes no answers and says so in its exit code.
- **A rebuild checks before it drops.** Every landed file has to be there and intact first.
- **Rules are data.** Columns and quality rules live in [`contracts/`](contracts); SQL is generated.

More: [architecture](docs/architecture.md), [deployment](docs/deployment.md), [runbook](docs/runbook.md),
[decisions](docs/adr), [engineering audit](docs/engineering-audit.md).

## Run it

You need Docker and [uv](https://docs.astral.sh/uv/).

```bash
cp .env.example .env
docker compose up -d --build --wait
uv sync
uv run medallion seed        # 240 days of simulated trading
uv run medallion run         # extract, load, 51 data tests, five answers as CSV
```

### Demo: history that does not move

```bash
uv run medallion history 11
uv run medallion move-customer 11 Kochi
uv run medallion run
uv run medallion history 11          # two versions; past revenue stays with the old city
```

### Demo: a partner breaks its API

```bash
uv run medallion drift rename_column
uv run medallion simulate --days 3
uv run medallion run                 # reports the drift; returns go to quarantine, the rest loads (exit code 4)
uv run medallion status
# in contracts/returns.yaml change `aliases: []` of `quantity` to `aliases: [qty]`, then:
uv run medallion load --replay b000003
uv run medallion drift none
```

### Tests

```bash
uv run pytest tests/unit -n 3 -k "not snowflake-emulated"
uv run pytest tests/unit -n 3 -k snowflake-emulated
uv run pytest tests/integration          # needs the Compose stack; one process, they share a Postgres
```

The emulated half is slow because `fakesnow` translates every statement in Python. Use fewer workers
if memory is short.

### Snowflake

Run [`setup.sql`](platforms/snowflake/setup.sql) as an administrator, fill in the `SNOWFLAKE_*` lines in
`.env`, then:

```bash
uv sync --extra snowflake
uv run medallion run --platform snowflake
uv run medallion compare .data/answers/duckdb .data/answers/snowflake
```

## What I measured

DuckDB platform, 23 December 2026, 157 days of simulated trading, with the 40 data tests of that version:

| Batch | Rows landed | Quarantined | Data tests |
|---|---|---|---|
| 1, first load | 101,780 | 200 (0.20%) | 40 of 40 pass |
| 2, one customer moves city | 113 | 0 | 40 of 40 pass |
| 3, after the partner renamed a column | 1,822 | 141, then 1 after the alias and a replay | 40 of 40 pass |

Dropping every layer and rebuilding from the landed files gave the same five answers, byte for byte.

Each data test (51 today) is also shown to *fail* on data damaged in the way it should catch.

**Not measured:** load times, because the laptop was short of memory during these runs and the numbers
would mislead; the `full` profile (500,000 orders); anything on a real Snowflake account.

## What I would do next

1. Run on a Snowflake trial account and record time and credits.
2. Port to Databricks with Auto Loader and `AUTO CDC`, then to Fabric, comparing the five answers each time.
3. Replace the triggers with log-based capture and trim the change log.
