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
| `src/medallion/sqlgen.py` | Contracts to SQL. The `Dialect` class is the whole dialect difference |
| `src/medallion/platforms.py` | What a new platform must implement: run SQL, load a file |
| `sql/gold`, `sql/questions` | Shared SQL, run unchanged on every platform |
| `tests/data/checks.yaml` | The 40 data tests, one definition for every platform |

## Rules for replays

- **Bronze:** the batch's rows are deleted and loaded again in the same transaction.
- **Silver:** a row only replaces one with a lower `sequence_no`. If the same change was delivered
  twice, the earliest batch owns it, so the order of loading does not matter.
- **Quarantine:** rejects are never deleted. `resolved_at` is set when a later change, or a replay
  under a fixed contract, makes the row good.
- **Gold:** everything the batch touched is rebuilt from Silver. Surrogate keys are hashes of the
  customer and the change that opened the version, so a rebuild gives the same keys.

A *stricter* rule does not remove rows that Silver already accepted. Run `medallion load --rebuild`
after tightening a contract.

## Known limits

- Triggers add write cost to the source. For a busy database, use log-based capture instead.
- `shop.sim_now` lets the simulator set the change log's clock. Remove `cdc.clock()` from a real source.
- `sequence_no` for returns is the partner's `event_id`. The extractor re-reads the last 100 events
  because the partner does not promise that ids become visible in order; a longer delay would be missed.
- `cdc.change_log` is never trimmed. A real deployment needs a retention job behind the watermark.
