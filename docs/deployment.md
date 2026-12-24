# Deployment

**State.** The DuckDB platform is tested end to end. The Snowflake platform has only run on an emulator:
run it on a trial account and compare the answers before you rely on it.

## 1. Prepare the source database

1. Run `source/sql/02_change_log.sql` as an administrator. In a real shop, first replace the body of
   `cdc.clock()` with `SELECT clock_timestamp()`: the setting it reads exists only for the simulator.
2. Run `source/sql/05_roles.sh`. It creates a login that can only read, and lets the triggers write the log
   without giving applications the right to. It needs a superuser. On a managed service without one, first
   grant the administrator membership in `medallion_change_writer`, and that role `CREATE` on schema `cdc`.
   A local stack made before this script existed needs it too, or leave the two `EXTRACTOR_*` settings out:
   `docker compose exec -e EXTRACTOR_DB_PASSWORD=... postgres bash /docker-entrypoint-initdb.d/05_roles.sh`
3. If the shop already has rows, run `source/backfill_existing_rows.sql` once.
4. Connect directly to Postgres, not through PgBouncer in transaction mode: the lock that keeps two
   extractors apart belongs to a session.

## 2. Settings

Environment variables, or a `.env` file in the working directory. Do not put quotes around values in a file
for `docker run --env-file`: Docker passes them on.

| Name | Meaning |
|---|---|
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` | The source database |
| `EXTRACTOR_DB_USER`, `EXTRACTOR_DB_PASSWORD` | The read-only login. Without it, `PGUSER` is used |
| `PGSSLMODE` | Set `verify-full` (with `PGSSLROOTCERT`) unless the database is on the same machine |
| `LANDING` | `s3` (default) or `local`, a folder under `MEDALLION_DATA` |
| `S3_BUCKET`, `S3_REGION` | The landing zone. The bucket must exist |
| `S3_ACCESS_KEY`, `S3_SECRET_KEY` | Leave out on AWS to use the role or profile |
| `S3_ENDPOINT` | Only for S3 look-alikes. Use `https` outside one machine |
| `S3_CREATE_BUCKET` | `true` only for the local stack |
| `PARTNER_URL` | The returns API |
| `FX_START` | A date before your oldest order |
| `MEDALLION_DATA` | Where the DuckDB file and the answers go |
| `MEDALLION_CONTRACTS` | A folder with your own contracts, if not the packaged ones |

## 3. Run it on a schedule

```bash
docker build -t medallion .
docker run --rm --env-file prod.env -v lakehouse:/data medallion run
```

Against the local stack: `docker compose run --rm --build pipeline run`.

Runs must not overlap. With cron:

```
15 2 * * *  flock -n /tmp/medallion.lock docker run --rm --env-file /etc/medallion.env -v lakehouse:/data medallion run || /usr/local/bin/alert "medallion exit $?"
```

Send an alert for every exit code except 0. The [runbook](runbook.md) explains each one.

## 4. Backup, upgrade, retention

- **Back up the landing zone.** It is the only state that cannot be made again: everything else is rebuilt
  from it. Turn on versioning, and give write access to the extractor only.
- **Upgrade:** install the new version and run. If the tables changed, the loader says so and changes
  nothing; run `medallion load --rebuild`. Readers see part of the history until it has finished.
- **On Snowflake**, run `platforms/snowflake/masking.sql` again after a rebuild, which creates new tables
  without the policies. The policies cover email and phone in Silver, not the payloads in Bronze and
  quarantine, which only the loader role can read.
- **Never expire the landing zone.** Loading and rebuilding need every batch from the first one on.
- **Retention is yours to set** for `cdc.change_log` and the Snowflake stage. Trim the change log with the two values under `next` in the newest manifest, and keep the last landed row, by which
  the extractor recognises its source:
  `DELETE FROM cdc.change_log WHERE tx_id < '<low_tx>'::xid8 AND change_id < <first value of last_change>`
- **Personal data:** read the limits in [architecture](architecture.md) before loading real customers.
