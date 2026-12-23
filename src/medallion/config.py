"""Settings from the environment, with .env as a fallback."""

import os
from pathlib import Path

ROOT = Path(os.environ.get("MEDALLION_ROOT", Path(__file__).resolve().parents[2]))
DATA = Path(os.environ.get("MEDALLION_DATA", ROOT / ".data"))


def _load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


_load_dotenv(ROOT / ".env")


def env(name: str, default: str | None = None) -> str:
    value = os.environ.get(name) or default
    if value is None:
        raise SystemExit(f"{name} is not set. Copy .env.example to .env first.")
    return value


def pg_dsn(database: str | None = None) -> str:
    return (
        f"host={env('PGHOST')} port={env('PGPORT')} dbname={database or env('PGDATABASE')} "
        f"user={env('PGUSER')} password={env('PGPASSWORD')} connect_timeout=10"
    )
