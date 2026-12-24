#!/bin/bash
# Two roles that keep the pipeline's rights small. Runs on a new database by itself; on an existing one
# run it once as a superuser, with POSTGRES_USER, POSTGRES_DB and EXTRACTOR_DB_PASSWORD set.
set -euo pipefail
if [ -z "${EXTRACTOR_DB_PASSWORD:-}" ]; then
  echo "EXTRACTOR_DB_PASSWORD is not set: the extractor will use the administrator login" >&2
else  # not `exit`: the Postgres image may source this file, and that would end its own start
psql -v ON_ERROR_STOP=1 -v pw="$EXTRACTOR_DB_PASSWORD" -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
BEGIN;
-- The extractor reads the shop and its change log, and nothing else.
CREATE ROLE medallion_extractor LOGIN PASSWORD :'pw';
GRANT USAGE ON SCHEMA shop, cdc TO medallion_extractor;
GRANT SELECT ON ALL TABLES IN SCHEMA shop TO medallion_extractor;
GRANT SELECT ON cdc.change_log TO medallion_extractor;

-- The trigger writes the log with its own rights. An application can then change the shop without
-- being able to write history by hand.
CREATE ROLE medallion_change_writer NOLOGIN;
GRANT USAGE ON SCHEMA cdc TO medallion_change_writer;
GRANT INSERT ON cdc.change_log TO medallion_change_writer;
ALTER FUNCTION cdc.capture() SECURITY DEFINER;
ALTER FUNCTION cdc.capture() SET search_path = pg_catalog, pg_temp;
ALTER FUNCTION cdc.capture() OWNER TO medallion_change_writer;
REVOKE EXECUTE ON FUNCTION cdc.capture() FROM PUBLIC;
COMMIT;
SQL
fi
