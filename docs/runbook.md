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
| `does not match the checksum` | A landed file was changed | Nothing was loaded. Restore the file, or delete that batch and every later one, manifests included, and extract again |
| A source shows `failed` | The API was down or changed shape | Run again. Its cursor did not move, so nothing is lost |
| `WARNING ... rows quarantined` | More than 1% of a batch was rejected | `medallion status` shows the rule. See below |
| Reconciliation `skip` | A source transaction was open during extraction | Run again when it has finished |
| Reconciliation `fail` | Rows were lost or changed | Stop using the answers. Compare `ops.current_*` with the source |
| Very old open transaction in Postgres | It holds back every later change | `SELECT pid, xact_start, query FROM pg_stat_activity ORDER BY xact_start` |

**A partner renamed a column.** Add the new name under `aliases` in the contract, then replay the
affected batches. Bronze kept the payload, so nothing has to be fetched again.

**A rule was too strict.** Loosen it and replay. **A rule was too loose.** Tighten it and use
`--rebuild`, because a replay does not remove rows Silver has already accepted.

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
