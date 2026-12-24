"""Settings from the environment, with .env as a fallback."""

import os
import re
from pathlib import Path

from psycopg.conninfo import make_conninfo

_PACKAGED = Path(__file__).parent / "_files"  # sql, contracts and checks travel inside the wheel
_INSTALLED = _PACKAGED.exists()
ROOT = Path(os.environ.get("MEDALLION_ROOT") or (_PACKAGED if _INSTALLED else Path(__file__).resolve().parents[2]))
HOME = Path.cwd() if _INSTALLED else ROOT  # where .env and .data are; never inside site-packages


def read_dotenv(path: Path) -> dict[str, str]:
    """KEY=value lines, read as Compose reads them: quotes come off, and so does a comment after a space."""
    if not path.exists():
        return {}
    found = {}
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = (part.strip() for part in line.split("=", 1))
        quoted = re.match(r"""(['"])(.*?)\1\s*(#.*)?$""", value)
        found[key] = quoted[2] if quoted else re.sub(r"(^|\s+)#.*$", "", value)
    return found


for _key, _value in read_dotenv(HOME / ".env").items():
    os.environ.setdefault(_key, _value)

DATA = Path(os.environ.get("MEDALLION_DATA") or HOME / ".data")
CONTRACTS = Path(os.environ.get("MEDALLION_CONTRACTS") or ROOT / "contracts")


def optional(name: str) -> str | None:
    return os.environ.get(name) or None


def env(name: str, default: str | None = None) -> str:
    value = optional(name) or default
    if value is None:
        raise SystemExit(f"{name} is not set. Copy .env.example to .env first.")
    return value


def extractor_dsn() -> str:
    """The extractor only reads, so it gets its own login where one is set. See source/sql/05_roles.sh."""
    if optional("EXTRACTOR_DB_USER"):
        return make_conninfo(pg_dsn(), user=env("EXTRACTOR_DB_USER"), password=env("EXTRACTOR_DB_PASSWORD"))
    return pg_dsn()


def pg_dsn(database: str | None = None) -> str:
    return make_conninfo(
        host=env("PGHOST"),
        port=env("PGPORT"),
        dbname=database or env("PGDATABASE"),
        user=env("PGUSER"),
        password=env("PGPASSWORD"),
        connect_timeout=10,
    )
