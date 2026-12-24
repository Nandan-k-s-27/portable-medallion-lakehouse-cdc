# Architecture

## From source to answers

1. **Change log.** Triggers on the four `shop` tables write every insert, update and delete to
   `cdc.change_log`, with the transaction id and a commit-order-safe `change_id` per row.
2. **Extractor.** Lands one numbered batch: Parquet for the shop, JSON lines for the two APIs. The
   manifest is written last. It lists every file with its row count and checksum, and it holds the
   starting point of the next batch.
3. **Bronze.** One table per source table, payload untouched, with batch, file and row lineage.
4. **Silver.** SQL generated from `contracts/*.yaml` types each field and applies the rules. Good
   rows are merged; bad rows go to `quarantine.rejected_rows` with the ids of the failed rules.
5. **Gold.** `dim_customer` (SCD2), `dim_product`, `dim_date`, `fact_sales`, and five views.

Steps 3 to 5 for one batch are **one transaction**. A batch is loaded completely or not at all.

## Where things are

| Path | What it holds |
|---|---|
| `contracts/` | Columns, keys and rules per table. Changing a rule means editing YAML only |
| `source/` | Shop schema, change log and the partner API |
| `src/medallion/manifest.py` | What a manifest must look like before anything believes it |
| `src/medallion/sqlgen.py` | Contracts to SQL. The `Dialect` class is the whole dialect difference |
| `src/medallion/platforms.py` | What a new platform must implement: run SQL, load a file |
| `sql/gold`, `sql/questions` | Shared SQL, run unchanged on every platform |
| `tests/data/checks.yaml` | The 51 data tests with their severity, one definition for every platform |

## Rules for replays

- **Bronze:** the batch's rows are deleted and loaded again from the landed files, in the same transaction.
  Bronze is not a backup: without the landed files there is no replay.
- **Silver:** a row only replaces one with a lower `sequence_no`. If the same change was delivered
  twice, the earliest batch owns it, so the order of loading does not matter.
- **Quarantine:** a reject is known by its change and content, so the same bad event in five batches is
  one reject. Only a rebuild deletes them. `resolved_at` is set when a later change, or a replay
  under a fixed contract, makes the row good.
- **Gold:** everything the batch touched is rebuilt from Silver. Surrogate keys are hashes of the
  customer and the change that opened the version, so a rebuild gives the same keys.

A *stricter* rule does not remove rows that Silver already accepted. Run `medallion load --rebuild`
after tightening a contract. A new column or type needs it too, and the loader refuses to go on without.

## What is checked before it is believed

| Input | Check | If it fails |
|---|---|---|
| The source database | Transaction ids did not go back, and the last landed change is still there | Extraction stops |
| The partner and exchange rate answers | Shape, ids that fit, pages that advance | That source is `failed`; the shop still lands |
| A manifest | Every field, then each file's checksum | The batch is refused |
| The landing zone | It still holds the batches that were loaded | Loading stops |
| The tables | They were made for these contracts | Loading stops and asks for `--rebuild` |

## Known limits

- Triggers add write cost to the source. For a busy database, use log-based capture instead.
- `shop.sim_now` lets the simulator set the change log's clock. Remove `cdc.clock()` from a real source.
- `sequence_no` for returns is the partner's `event_id`. The extractor re-reads the last 100 events
  because the partner does not promise that ids become visible in order; a longer delay would be missed.
- A partner event must not change after it is published. A correction needs a new `event_id`; the same id
  with other content is ignored.
- **Personal data is not erased.** Deleting a customer at the source is history here: name, email and
  phone stay in the change log, the landing zone, Bronze, Silver and quarantine, and the name in Gold.
  Do not load real customers until your retention and erasure rules are covered.
- `TRUNCATE` and a changed primary key are not captured by the triggers. Reconciliation reports both.
- One loader at a time. DuckDB enforces it; on Snowflake the scheduler has to.
- `cdc.change_log` is never trimmed. A real deployment needs a retention job behind the watermark.
