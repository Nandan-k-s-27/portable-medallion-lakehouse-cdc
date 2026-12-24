import json

import psycopg
import pytest

from medallion import config, landing


@pytest.mark.parametrize("password", ["plain", "two words", "back\\slash", "it's", "a@b/c%d", "x host=evil.example"])
def test_any_password_reaches_postgres_unchanged(monkeypatch, password):
    for name, value in [("PGHOST", "db"), ("PGPORT", "5432"), ("PGDATABASE", "retail"), ("PGUSER", "u")]:
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("PGPASSWORD", password)
    parts = psycopg.conninfo.conninfo_to_dict(config.pg_dsn())
    assert (parts["host"], parts["password"]) == ("db", password)


def test_dotenv_is_read_the_way_compose_reads_it(tmp_path):
    path = tmp_path / ".env"
    text = "A=1\n# note\nB='two words' # why\nC=\"x\"\nD=p#ss # why\nE=\nF = spaced\nnot a setting\n"
    path.write_text(text, encoding="utf-8-sig")  # Notepad adds a byte order mark
    assert config.read_dotenv(path) == {"A": "1", "B": "two words", "C": "x", "D": "p#ss", "E": "", "F": "spaced"}
    assert config.read_dotenv(tmp_path / "missing") == {}


@pytest.mark.parametrize("kind", ["gcs", "S3 bucket", "loacl"])
def test_a_landing_zone_nobody_knows_is_refused(monkeypatch, kind):
    monkeypatch.setenv("LANDING", kind)
    with pytest.raises(SystemExit, match="LANDING"):
        landing.open_landing()


class FakeS3:
    """Only what S3Landing needs to find out that its bucket is missing."""

    def __init__(self, monkeypatch):
        import boto3

        self.options, self.created = {}, []
        monkeypatch.setattr(boto3, "client", self.client)

    def client(self, _service, **options):
        self.options = options
        return self

    def head_bucket(self, Bucket):  # noqa: N803
        from botocore.exceptions import ClientError

        raise ClientError({"ResponseMetadata": {"HTTPStatusCode": 404}, "Error": {}}, "HeadBucket")

    def create_bucket(self, Bucket):  # noqa: N803
        self.created.append(Bucket)


def test_a_missing_bucket_is_an_error_unless_creating_it_was_asked_for(monkeypatch):
    s3 = FakeS3(monkeypatch)
    monkeypatch.delenv("S3_CREATE_BUCKET", raising=False)
    with pytest.raises(SystemExit, match="lanidng"):
        landing.S3Landing("lanidng")
    assert s3.created == []
    monkeypatch.setenv("S3_CREATE_BUCKET", "true")
    landing.S3Landing("landing")
    assert s3.created == ["landing"]


def test_without_keys_the_usual_aws_credentials_apply(monkeypatch):
    s3 = FakeS3(monkeypatch)
    for name in ("S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_REGION"):
        monkeypatch.delenv(name, raising=False)
    landing.S3Landing("landing", create=True)
    assert [s3.options[k] for k in ("endpoint_url", "aws_access_key_id", "aws_secret_access_key")] == [None] * 3
    monkeypatch.setenv("S3_ACCESS_KEY", "only half")
    with pytest.raises(SystemExit, match="S3_SECRET_KEY"):
        landing.S3Landing("landing", create=True)


# --- the manifest is input, not code ------------------------------------------------------------


def edit(manifest, *path, value):
    for step in path[:-1]:
        manifest = manifest[step]
    manifest[path[-1]] = value


@pytest.mark.parametrize(
    "path, value",
    [
        (("batch_id",), "b000007"),
        (("batch_no",), "1); DROP TABLE x"),
        (("extracted_at",), "now', 1); --"),
        (("files", 0, "table"), "../../outside"),
        (("files", 0, "table"), "products"),
        (("files", 0, "format"), "csv"),
        (("files", 0, "path"), "batches/b000001/orders/../../../x.parquet"),
        (("files", 0, "path"), "batches/b000009/orders/part-0000.parquet"),
        (("files", 0, "rows"), "1"),
        (("files", 0, "sha256"), "short"),
        (("sources", "shop", "status"), "ok'"),
        (("sources", "x'y"), {"status": "ok", "rows": 0}),
        (("source_totals", "consistent"), "TRUE"),
        (("source_totals", "metrics", 0, 0), "rows'"),
        (("source_totals", "metrics", 0, 1), "all'"),
        (("source_totals", "metrics", 0, 2), "(SELECT 42)"),
        (("files",), None),
    ],
)
def test_a_manifest_that_was_tampered_with_changes_nothing(lake, path, value):
    if lake.platform.name != "duckdb":
        pytest.skip("refused before any SQL runs, so the platform does not matter")
    from .conftest import order

    batch = lake.land(("orders", "I", "2025-04-01 00:00:00", order(1)))
    manifest = lake.landing.manifest(batch)
    edit(manifest, *path, value=value)
    lake.landing.put(f"batches/{batch}/manifest.json", json.dumps(manifest).encode())
    with pytest.raises(ValueError, match="manifest"):
        lake.load(batch)
    assert lake.rows("SELECT COUNT(*) FROM bronze.orders_raw") == [(0,)]
    assert not (lake.folder / "cache").exists()


@pytest.mark.parametrize("batch", ["../b000001", "b1", "b000001'", "b000001\n"])
def test_a_batch_name_that_is_not_one_is_refused(lake, batch):
    with pytest.raises(ValueError, match="batch"):
        lake.load(batch)


def test_a_total_that_is_not_a_number_does_not_block_the_batch(lake):
    batch = lake.land(("orders", "I", "2025-04-01 00:00:00", {"order_id": 1}))
    manifest = lake.landing.manifest(batch)
    manifest["source_totals"]["metrics"] = [["daily_amount", "infinity", "NaN"], ["rows_orders", "all", "-1.50"]]
    lake.landing.put(f"batches/{batch}/manifest.json", json.dumps(manifest).encode())
    lake.load(batch)
    assert [v for (v,) in lake.rows("SELECT value FROM ops.source_totals ORDER BY metric")] == [None, -1.5]
