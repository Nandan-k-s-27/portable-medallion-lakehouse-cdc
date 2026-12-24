# Runbook

## Daily use

| Task | Command |
|---|---|
| Extract, load, test, answer | `uv run medallion run` |
| Recent runs and open quarantine | `uv run medallion status` |
| Load one batch again | `uv run medallion load --replay b000007` |
| Rebuild every layer from the landed files | `uv run medallion load --rebuild` |

## When something is wrong

| Symptom | Likely cause | What to do |
|---|---|---|
| `another extractor holds the lock` | A run is still going | Wait. The lock ends with its database session |
| `does not match the checksum` | A landed file was changed | Nothing was loaded. Restore the file from the backup. Without one: delete that batch and every later one, manifests included, then `medallion extract`, then `load --rebuild` |
| `is not the ... that was loaded`, `not in the landing zone` | The landing zone was emptied, replaced or rewound, or `S3_BUCKET` is wrong | Correct the setting. If the landing zone is right, copy the DuckDB file, then `medallion extract` and `load --rebuild`. This needs a change log that still has the lost changes; if it was trimmed, restore the landing zone |
| `tables were created for other contracts` | A contract column changed, the project was upgraded, or a rebuild was cut off | `load --rebuild` |
| `rebuild_finished` fails | A rebuild was cut off while loading | `medallion load` continues it |
| `fact_to_exactly_one_exchange_rate` fails | Orders older than the first exchange rate | Set `FX_START` before the oldest order and run again |
| `Was it restored or moved?` | The source database is not the one the last batch came from | See "The source database was replaced" |
| `in use by another process` (exit code 5) | A load is running | Wait. DuckDB allows one writer, or many readers |
| A source shows `failed` | The API was down or changed shape | Run again. Its cursor did not move, so nothing is lost |
| `WARNING ... rows quarantined` | More than 1% of a batch was rejected | `medallion status` shows the rule. See below |
| Reconciliation `skip` | A source transaction was open during extraction | Run again when it has finished |
| Reconciliation `fail` | Rows were lost or changed | Stop using the answers. Compare `ops.current_*` with the source |
| `shop_changes_not_held_back` fails | A transaction open for over 12 hours holds back every later change | `SELECT pid, xact_start, query FROM pg_stat_activity ORDER BY xact_start` |

**A partner renamed a column.** Add the new name under `aliases` in the contract, then replay the
affected batches. Bronze kept the payload, so nothing has to be fetched again.

**One batch cannot be loaded.** Later batches wait behind it, on purpose: skipping it would lose its
changes. `status` shows the reason. Fix the contract or the code and run again.

**A rule was too strict.** Loosen it and replay. **A rule was too loose.** Tighten it and use
`--rebuild`, because a replay does not remove rows Silver has already accepted.

**The source database was replaced.** After a restore to an earlier moment, or a move to another cluster,
Postgres hands out ids that were used before, and new changes would look like old ones. The extractor stops
instead. There is no safe way to move the position by hand. Start a new history:

1. Point `S3_BUCKET` at a new, empty bucket and keep the old one.
2. If the change log did not come along complete, empty it and run `source/backfill_existing_rows.sql`.
3. Move the DuckDB file away (on Snowflake, use a new database), then `medallion run`.

Customer history from before the replacement stays in the old lakehouse.

## Exit codes of `medallion run`

| Code | Meaning | Answers |
|---|---|---|
| 0 | Everything passed. Warnings are printed | Written |
| 1 | Error. It is in the output, and in `status` unless the lakehouse could not be opened; set `MEDALLION_DEBUG=1` for the traceback | Not written |
| 3 | A data test that guards the numbers failed. `medallion answers` refuses too | Not written; the files are from an earlier run |
| 4 | A source failed, data is late, or a table was mostly rejected | Written |
| 5 | Another run is in progress | Not written |

## Failure drills

Every drill is an automated test, so it runs on each pull request. Last local run: 23 December 2026.

| Drill | Result | Test |
|---|---|---|
| Kill the extractor at write 1, 3 and 7 | No batch is visible. The next run lands every change once | `test_an_extractor_killed_at_any_write...` |
| Load the same batch twice | Gold does not change | `test_replaying_any_past_batch...` |
| Load batches in the wrong order | Same Gold as in order | `test_batches_loaded_out_of_order...` |
| Rename a partner column | Rows go to quarantine as `R03_quantity_missing`, other tables load, an alias recovers them | `test_a_renamed_partner_column...` |
| Hold a source transaction open | Its rows arrive in the next batch. A reader using "id above the last one" would have lost them | `test_a_transaction_that_commits_late...` |
| Take the partner API down | The shop still loads, only the partner freshness test fails, the next run catches up | `test_a_partner_outage...` |
| Lose the connection halfway through a load | Everything rolls back, the retry works | `test_a_failure_halfway...` |
| Damage a landed file | Refused before anything is loaded | `test_a_damaged_file_is_refused...` |

## Teardown

- Local: `docker compose down -v` and delete `.data/`.
- Snowflake: `platforms/snowflake/teardown.sql`. It deletes the database and everything in it.
