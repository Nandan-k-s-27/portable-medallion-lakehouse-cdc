# Porting notes

Written while building. Snowflake entries come from its documentation and the `fakesnow` emulator;
**nothing here has run on a real Snowflake account yet**.

## What had to differ between DuckDB and Snowflake

| Concern | DuckDB | Snowflake |
|---|---|---|
| Payload type | `JSON` | `VARIANT` |
| Read a field | `payload ->> '$.city'` | `payload:city::VARCHAR` |
| Text with an offset to UTC | `TRY_CAST(x AS TIMESTAMPTZ) AT TIME ZONE 'UTC'` | `CONVERT_TIMEZONE('UTC', TRY_CAST(x AS TIMESTAMP_TZ))::TIMESTAMP_NTZ` |
| Load a file | `read_parquet`, `read_json` | `PUT`, then `COPY INTO` |

Everything else is one shared text: the merge, SCD2, the fact table, five answers and 51 tests.

## Traps

- **`CAST('...+05:30' AS TIMESTAMP)` drops the offset in DuckDB** and gives a wrong time without an
  error. Cast to `TIMESTAMPTZ` first.
- **`CONCAT_WS` with a NULL** returns NULL on Snowflake and skips the NULL on DuckDB. A hash built on it
  would differ, so every input is wrapped in `COALESCE` first.
- **Arrays of rule ids** are written differently everywhere. A comma-separated string is portable.
- **`COPY INTO` remembers files.** A replay deletes a batch's rows and copies the file again; without
  `FORCE = TRUE` Snowflake would skip it and the batch would be gone.
- **DDL commits an open transaction on Snowflake.** Work tables are therefore permanent and emptied
  with `DELETE`, not created per batch.
- **`DATE_TRUNC` on a date** returns a timestamp in DuckDB and a date in Snowflake. Cast it.
- **Division of decimals** has different result scales. Exchange factors are cast to
  `DECIMAL(18, 8)` once; after that only exact multiplication and sums are used.

## What the emulator cannot show

- `fakesnow` runs Snowflake SQL by translating it to DuckDB. It proves that the statements are
  understood and the logic holds. It does not prove performance, cost, grants or exact rounding.
- It cannot read fields from JSON files in `COPY`, so tests feed it Parquet instead. The JSON
  `COPY` statement is only parsed, never executed.
- `platforms/snowflake/*.sql` (roles, monitor, masking) is only parsed.

## Still to port: Databricks and Fabric

| Step | Databricks | Fabric |
|---|---|---|
| Landing | Unity Catalog volume | Lakehouse `Files/` |
| Bronze | Auto Loader with `availableNow` | Notebook or Copy job |
| SCD2 | `AUTO CDC ... STORED AS SCD TYPE 2`: columns become `__START_AT` and `__END_AT`, and a delete closes the last version instead of adding a deleted one, so the views need an adapter | The shared SQL rebuild, in a notebook |
| Fields | `payload:city` on `VARIANT`, or `get_json_object` | `get_json_object` |
