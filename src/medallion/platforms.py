"""Platform adapters. Everything a port must provide is on `Platform`; the rest is shared SQL."""

import re
from pathlib import Path

from .config import DATA, ROOT, env
from .sqlgen import DUCKDB, SNOWFLAKE, Dialect

SCHEMAS = ["bronze", "silver", "gold", "quarantine", "work", "ops"]


class Busy(RuntimeError):
    """Another process is using the lakehouse."""


class Platform:
    name: str
    dialect: Dialect
    transactional_ddl = False  # True if DROP TABLE can be rolled back

    def execute(self, sql: str) -> list[tuple]:
        raise NotImplementedError

    def columns(self, sql: str) -> tuple[list[str], list[tuple]]:
        """Column names (lower case) and rows of a query."""
        raise NotImplementedError

    def load_file(self, table: str, batch_id: str, entry: dict, local: Path, loaded_at: str) -> None:
        """Append one landed file to a Bronze table."""
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError

    def __enter__(self) -> "Platform":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def script(self, path: Path, **params: str) -> None:
        for statement in split_sql(path.read_text(encoding="utf-8")):
            self.run(statement, **params)

    def run(self, sql: str, **params: str) -> list[tuple]:
        return self.execute(bind(sql, **params))


def bind(sql: str, **params: str) -> str:
    """Replace :name with a quoted literal. Values are batch ids and timestamps this code made."""
    for name, value in params.items():
        if name == "json_type":
            sql = sql.replace(":json_type", value)
            continue
        if not re.fullmatch(r"[0-9A-Za-z_:. -]+", value):
            raise ValueError(f"unsafe value for {name}: {value!r}")
        sql = re.sub(rf"(?<!:):{name}\b", f"'{value}'", sql)
    return sql


def split_sql(text: str) -> list[str]:
    text = re.sub(r"--[^\n]*", "", text)
    return [part.strip() for part in text.split(";") if part.strip()]


BRONZE_COLUMNS = (
    "payload, _payload_hash, _ingested_at, sequence_no, op, changed_at, _batch_id, _source_file, _source_row"
)


class DuckDBPlatform(Platform):
    """The local reference build. Runs the same SQL as Snowflake, at no cost."""

    name, dialect = "duckdb", DUCKDB
    transactional_ddl = True

    def __init__(self, path: str | Path | None = None, read_only: bool = False):
        import duckdb

        target = str(path or DATA / "lakehouse.duckdb")
        if read_only and not Path(target).exists():
            raise SystemExit("Nothing is loaded yet. Run `medallion run` first.")
        if target != ":memory:":
            Path(target).parent.mkdir(parents=True, exist_ok=True)
        try:
            self.connection = duckdb.connect(target, read_only=read_only)
        except duckdb.IOException as error:  # one writer, or any number of readers
            if "Could not set lock" in str(error) or "used by another process" in str(error):
                raise Busy(f"{target} is in use by another process. Is a load running?") from error
            raise
        self.connection.execute("SET memory_limit = '2GB'")
        self.connection.execute("SET TimeZone = 'UTC'")  # or a time without a zone means the machine's own

    def execute(self, sql: str) -> list[tuple]:
        return self.connection.execute(sql).fetchall()

    def columns(self, sql: str) -> tuple[list[str], list[tuple]]:
        cursor = self.connection.execute(sql)
        return [d[0].lower() for d in cursor.description], cursor.fetchall()

    def load_file(self, table: str, batch_id: str, entry: dict, local: Path, loaded_at: str) -> None:
        if entry["format"] == "parquet":
            source = f"read_parquet('{_quote(local)}')"
        else:
            source = (
                f"read_json('{_quote(local)}', format = 'newline_delimited', columns = {{source_row: 'BIGINT',"
                " sequence_no: 'BIGINT', op: 'VARCHAR', changed_at: 'VARCHAR', payload: 'JSON',"
                " payload_hash: 'VARCHAR'})"
            )
        self.execute(
            f"INSERT INTO bronze.{table}_raw ({BRONZE_COLUMNS})"
            f" SELECT CAST(payload AS JSON), payload_hash, TIMESTAMP '{loaded_at}', sequence_no, op,"
            f" CAST(changed_at AS TIMESTAMP), '{batch_id}', '{entry['path']}', source_row FROM {source}"
        )

    def close(self) -> None:
        self.connection.close()


class SnowflakePlatform(Platform):
    """Needs platforms/snowflake/setup.sql to have been run once by an administrator."""

    name, dialect = "snowflake", SNOWFLAKE

    def __init__(self, connection=None):
        if connection is None:
            import snowflake.connector

            connection = snowflake.connector.connect(
                account=env("SNOWFLAKE_ACCOUNT"),
                user=env("SNOWFLAKE_USER"),
                authenticator="SNOWFLAKE_JWT",
                private_key_file=env("SNOWFLAKE_PRIVATE_KEY_FILE"),
                role=env("SNOWFLAKE_ROLE"),
                warehouse=env("SNOWFLAKE_WAREHOUSE"),
                database=env("SNOWFLAKE_DATABASE"),
                session_parameters={
                    "QUERY_TAG": "medallion",
                    "TIMEZONE": "UTC",
                    "TIMESTAMP_TYPE_MAPPING": "TIMESTAMP_NTZ",
                },
            )
        self.connection = connection

    def execute(self, sql: str) -> list[tuple]:
        with self.connection.cursor() as cursor:
            return cursor.execute(sql).fetchall()

    def columns(self, sql: str) -> tuple[list[str], list[tuple]]:
        with self.connection.cursor() as cursor:
            rows = cursor.execute(sql).fetchall()
            return [d[0].lower() for d in cursor.description], rows

    def load_file(self, table: str, batch_id: str, entry: dict, local: Path, loaded_at: str) -> None:
        folder = f"@ops.landing/{batch_id}/{table}"
        self.execute(f"PUT 'file://{_quote(local)}' {folder}/ AUTO_COMPRESS = FALSE OVERWRITE = TRUE")
        self.execute(self.copy_statement(table, batch_id, entry, folder, local.name, loaded_at))

    @staticmethod
    def copy_statement(table: str, batch_id: str, entry: dict, folder: str, file: str, loaded_at: str) -> str:
        parquet = entry["format"] == "parquet"
        payload = "PARSE_JSON($1:payload::VARCHAR)" if parquet else "$1:payload"
        # FORCE: Snowflake remembers loaded files and would skip them on a replay, after the
        # replay had already deleted the batch's rows.
        return (
            f"COPY INTO bronze.{table}_raw ({BRONZE_COLUMNS}) FROM (SELECT {payload}, $1:payload_hash::VARCHAR,"
            f" '{loaded_at}'::TIMESTAMP_NTZ, $1:sequence_no::BIGINT, $1:op::VARCHAR,"
            f" $1:changed_at::TIMESTAMP_NTZ, '{batch_id}', '{entry['path']}', $1:source_row::BIGINT"
            f" FROM {folder}/) FILES = ('{file}') FILE_FORMAT = (TYPE = {'PARQUET' if parquet else 'JSON'})"
            " ON_ERROR = ABORT_STATEMENT FORCE = TRUE"
        )

    def close(self) -> None:
        self.connection.close()


def _quote(path: Path) -> str:
    return path.as_posix().replace("'", "''")


def open_platform(name: str, read_only: bool = False) -> Platform:
    if name == "duckdb":
        return DuckDBPlatform(read_only=read_only)
    if name == "snowflake":
        return SnowflakePlatform()
    raise SystemExit(f"Unknown platform {name!r}. Built so far: duckdb, snowflake.")


SQL = ROOT / "sql"
