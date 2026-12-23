"""Turns contracts into SQL. The only dialect differences are the few lines in `Dialect`."""

from dataclasses import dataclass

from .contracts import Column, Contract, Rule

LINEAGE = "sequence_no, op, changed_at, _batch_id, _source_file, _source_row"


@dataclass(frozen=True)
class Dialect:
    name: str
    json_type: str

    def field(self, name: str) -> str:
        """A payload field as text. Missing and JSON null both give SQL NULL."""
        return f"payload:{name}::VARCHAR" if self.name == "snowflake" else f"(payload ->> '$.{name}')"

    def cast(self, text: str, sql_type: str) -> str:
        if sql_type == "varchar":
            return text
        if sql_type == "timestamp":  # always UTC, stored without a zone
            if self.name == "snowflake":
                return f"CONVERT_TIMEZONE('UTC', TRY_CAST({text} AS TIMESTAMP_TZ))::TIMESTAMP_NTZ"
            return f"(TRY_CAST({text} AS TIMESTAMPTZ) AT TIME ZONE 'UTC')"
        return f"TRY_CAST({text} AS {sql_type.upper()})"


DUCKDB = Dialect("duckdb", "JSON")
SNOWFLAKE = Dialect("snowflake", "VARIANT")


def raw(dialect: Dialect, column: Column) -> str:
    names = [dialect.field(n) for n in (column.name, *column.aliases)]
    return names[0] if len(names) == 1 else f"COALESCE({', '.join(names)})"


def literal(value: object) -> str:
    return str(value) if isinstance(value, int | float) else "'" + str(value).replace("'", "''") + "'"


def key_text(contract: Contract, prefix: str = "") -> str:
    return " || '|' || ".join(f"COALESCE(CAST({prefix}{k} AS VARCHAR), '')" for k in contract.key)


# --- DDL ---------------------------------------------------------------------------------------


def ddl(contract: Contract, dialect: Dialect) -> list[str]:
    columns = ",\n  ".join(f"{c.name} {c.type.upper()}" for c in contract.columns.values())
    lineage = (
        "sequence_no BIGINT, op VARCHAR, changed_at TIMESTAMP,\n"
        "  _batch_id VARCHAR, _source_file VARCHAR, _source_row BIGINT"
    )
    return [
        f"CREATE TABLE IF NOT EXISTS bronze.{contract.bronze} (\n  payload {dialect.json_type},\n"
        f"  _payload_hash VARCHAR, _ingested_at TIMESTAMP,\n  {lineage}\n)",
        f"CREATE TABLE IF NOT EXISTS work.staged_{contract.table} (\n  {columns},\n"
        f"  payload {dialect.json_type}, failed_rules VARCHAR,\n  {lineage}\n)",
        f"CREATE TABLE IF NOT EXISTS silver.{contract.silver} (\n  {columns},\n  is_deleted BOOLEAN,\n  {lineage}\n)",
    ]


# --- Silver ------------------------------------------------------------------------------------


def rule_passes(rule: Rule, contract: Contract) -> str:
    """A condition that is TRUE for a good row. NULL counts as a failure; see `failed_rules`."""
    if rule.check == "required":
        return f"raw_{rule.column} IS NOT NULL"
    if rule.check == "min":
        test = f"{rule.column} >= {literal(rule.value)}"
    elif rule.check == "in":
        test = f"{rule.column} IN ({', '.join(literal(v) for v in rule.value)})"
    else:  # not_after_change: judged against the change, not today, so a replay decides the same way
        test = f"{rule.column} <= changed_at + INTERVAL '1 day'"
    reported_as_missing = any(r.check == "required" and r.column == rule.column for r in contract.rules)
    return f"(raw_{rule.column} IS NULL OR {test})" if reported_as_missing else test


def failed_rules(contract: Contract) -> str:
    """Ids of the failed rules, comma separated; empty for a good row.

    COALESCE(..., FALSE) wraps every rule here, once. Without it `NULL IN (...)` is neither true
    nor false and a missing value would pass silently.

    A delete only has to identify its row. Rejecting one for a bad amount would keep the row alive.
    """
    parts = []
    for rule in contract.rules:
        passes = f"COALESCE({rule_passes(rule, contract)}, FALSE)"
        if rule.column not in contract.key:
            passes = f"(op = 'D' OR {passes})"
        parts.append(f"CASE WHEN {passes} THEN '' ELSE '{rule.id} ' END")
    return "REPLACE(TRIM(" + "\n      || ".join(parts) + "), ' ', ',')"


def silver(contract: Contract, dialect: Dialect) -> list[str]:
    table, target = contract.table, f"silver.{contract.silver}"
    names = ", ".join(contract.columns)
    raws = ",\n    ".join(f"{raw(dialect, c)} AS raw_{c.name}" for c in contract.columns.values())
    typed = ",\n    ".join(f"{dialect.cast(f'raw_{c.name}', c.type)} AS {c.name}" for c in contract.columns.values())
    # A history table keeps one row per change; a current table keeps the newest row per key.
    keys = ("sequence_no",) if contract.kind == "history" else contract.key
    stored = [*contract.columns, "is_deleted", *LINEAGE.split(", ")]
    updates = ",\n    ".join(f"{c} = s.{c}" for c in stored if c not in keys)
    newer = "(s.sequence_no > t.sequence_no OR (s.sequence_no = t.sequence_no AND s._batch_id <= t._batch_id))"
    return [
        f"DELETE FROM work.staged_{table}",
        f"""INSERT INTO work.staged_{table} ({names}, payload, failed_rules, {LINEAGE})
WITH fields AS (
  SELECT
    {raws},
    payload, {LINEAGE}
  FROM bronze.{contract.bronze}
  WHERE _batch_id = :batch_id
),
typed AS (
  SELECT
    fields.*,
    {typed}
  FROM fields
)
SELECT
  {names}, payload,
  {failed_rules(contract)} AS failed_rules,
  {LINEAGE}
FROM typed""",
        # Rejects are never deleted. A replay adds only what is new and the UPDATE below closes
        # the ones that a later change or a fixed contract has made good.
        f"""INSERT INTO quarantine.rejected_rows
  (reject_id, source_table, key_value, payload, failed_rules, sequence_no, op, _batch_id,
   _source_file, _source_row, rejected_at, resolved_at)
SELECT r.reject_id, '{table}', r.key_value, r.payload, r.failed_rules, r.sequence_no, r.op, r._batch_id,
  r._source_file, r._source_row, :loaded_at, NULL
FROM (
  SELECT s.*, {key_text(contract, "s.")} AS key_value,
    MD5('{table}|' || s._source_file || '|' || CAST(s._source_row AS VARCHAR)) AS reject_id
  FROM work.staged_{table} AS s
  WHERE s.failed_rules <> ''
) AS r
LEFT JOIN quarantine.rejected_rows AS q ON q.reject_id = r.reject_id
WHERE q.reject_id IS NULL""",
        f"""MERGE INTO {target} AS t
USING (
  SELECT {names}, op = 'D' AS is_deleted, {LINEAGE}
  FROM work.staged_{table}
  WHERE failed_rules = ''
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY {", ".join(keys)} ORDER BY sequence_no DESC, _source_file, _source_row
  ) = 1
) AS s
ON {" AND ".join(f"t.{k} = s.{k}" for k in keys)}
WHEN MATCHED AND {newer} THEN UPDATE SET
    {updates}
WHEN NOT MATCHED THEN INSERT ({", ".join(stored)})
  VALUES ({", ".join(f"s.{c}" for c in stored)})""",
        f"""UPDATE quarantine.rejected_rows
SET resolved_at = :loaded_at
FROM (
  SELECT {key_text(contract)} AS key_value, MAX(sequence_no) AS sequence_no
  FROM {target} GROUP BY 1
) AS good
WHERE rejected_rows.source_table = '{table}' AND rejected_rows.resolved_at IS NULL
  AND rejected_rows.key_value = good.key_value AND rejected_rows.sequence_no <= good.sequence_no""",
    ]


def current_view(contract: Contract, dialect: Dialect) -> str:
    """The source table as Bronze implies it: accepted rows plus rows still in quarantine.

    Reconciliation compares this with the source, so a rejected row is accounted for, not lost.
    """
    columns = [*contract.key, *contract.reconcile]
    from_payload = ", ".join(
        f"{dialect.cast(raw(dialect, contract.columns[c]), contract.columns[c].type)} AS {c}" for c in columns
    )
    accepted = f"silver.{contract.silver}"
    if contract.kind == "history":
        partition = f"PARTITION BY {', '.join(contract.key)} ORDER BY sequence_no DESC"
        accepted = f"(SELECT * FROM {accepted} QUALIFY ROW_NUMBER() OVER ({partition}) = 1)"
    return f"""CREATE OR REPLACE VIEW ops.current_{contract.table} AS
WITH waiting AS (
  SELECT * FROM quarantine.rejected_rows
  WHERE source_table = '{contract.table}' AND resolved_at IS NULL
  QUALIFY ROW_NUMBER() OVER (PARTITION BY key_value ORDER BY sequence_no DESC, reject_id) = 1
)
SELECT {", ".join(f"s.{c}" for c in columns)}
FROM {accepted} AS s
LEFT JOIN waiting AS w ON w.key_value = {key_text(contract, "s.")}
WHERE NOT s.is_deleted AND w.key_value IS NULL
UNION ALL
SELECT {from_payload} FROM waiting"""
