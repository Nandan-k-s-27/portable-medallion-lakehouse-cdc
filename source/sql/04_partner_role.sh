#!/bin/bash
# The partner's API logs in as a role that can read nothing except the partner schema.
set -euo pipefail
psql -v ON_ERROR_STOP=1 -v pw="$PARTNER_DB_PASSWORD" -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
CREATE ROLE partner_api LOGIN PASSWORD :'pw';
GRANT USAGE ON SCHEMA partner TO partner_api;
GRANT SELECT ON partner.returns TO partner_api;
SQL
