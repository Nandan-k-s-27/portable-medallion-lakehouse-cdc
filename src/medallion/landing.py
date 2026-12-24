"""The landing zone: immutable files grouped by batch, published by writing the manifest last.

A batch without a manifest does not exist. That one rule makes the extractor safe to kill.
"""

import hashlib
import json
import re
from pathlib import Path

from .config import DATA, env, optional

BATCH_ID = re.compile(r"b[0-9]{6}")


def batch_id(number: int) -> str:
    return f"b{number:06d}"


class Landing:
    def put(self, key: str, data: bytes) -> None:
        raise NotImplementedError

    def get(self, key: str) -> bytes:
        raise NotImplementedError

    def keys(self, prefix: str) -> list[str]:
        raise NotImplementedError

    def delete(self, key: str) -> None:
        raise NotImplementedError

    def batches(self) -> list[str]:
        """Published batches, oldest first."""
        found = (k.split("/")[1] for k in self.keys("batches/") if k.endswith("/manifest.json"))
        return sorted(b for b in found if BATCH_ID.fullmatch(b))

    def manifest(self, batch: str) -> dict:
        return json.loads(self.get(f"batches/{batch}/manifest.json"))

    def fetch(self, batch: str, entry: dict, cache: Path) -> Path:
        """Copy one landed file to local disk and check it is the file the extractor wrote."""
        target = cache / batch / entry["table"] / Path(entry["path"]).name
        if not (target.exists() and _sha256(target.read_bytes()) == entry["sha256"]):
            data = self.get(entry["path"])
            if _sha256(data) != entry["sha256"]:
                raise ValueError(f"{entry['path']} does not match the checksum in its manifest")
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        return target


class LocalLanding(Landing):
    def __init__(self, root: Path):
        self.root = Path(root)

    def put(self, key: str, data: bytes) -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_name(path.name + ".partial")
        partial.write_bytes(data)
        partial.replace(path)

    def get(self, key: str) -> bytes:
        return (self.root / key).read_bytes()

    def keys(self, prefix: str) -> list[str]:
        files = (p for p in self.root.rglob("*") if p.is_file() and p.suffix != ".partial")
        return sorted(k for k in (p.relative_to(self.root).as_posix() for p in files) if k.startswith(prefix))

    def delete(self, key: str) -> None:
        (self.root / key).unlink()


class S3Landing(Landing):
    def __init__(self, bucket: str, create: bool | None = None):
        """Without S3_ENDPOINT this is AWS; without keys, boto3 finds the role or profile by itself."""
        import boto3
        from botocore.config import Config
        from botocore.exceptions import ClientError

        endpoint, key, secret = (optional(n) for n in ("S3_ENDPOINT", "S3_ACCESS_KEY", "S3_SECRET_KEY"))
        if bool(key) != bool(secret):
            raise SystemExit("Set both S3_ACCESS_KEY and S3_SECRET_KEY, or neither.")
        if create is None:
            create = env("S3_CREATE_BUCKET", "false").lower() == "true"
        self.bucket = bucket
        self.s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=key,
            aws_secret_access_key=secret,
            region_name=optional("S3_REGION") or ("us-east-1" if endpoint else None),
            config=Config(
                s3={"addressing_style": "path" if endpoint else "auto"},
                retries={"max_attempts": 5, "mode": "standard"},
            ),
        )
        try:
            self.s3.head_bucket(Bucket=bucket)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            if not create:  # a mistyped name would look like an empty landing zone and start from zero
                raise SystemExit(
                    f"The bucket {bucket!r} does not exist. Check S3_BUCKET, or set S3_CREATE_BUCKET=true"
                    " to have it created, which is meant for the local stack."
                ) from error
            self.s3.create_bucket(Bucket=bucket)

    def put(self, key: str, data: bytes) -> None:
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=data)

    def get(self, key: str) -> bytes:
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def keys(self, prefix: str) -> list[str]:
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return sorted(o["Key"] for page in pages for o in page.get("Contents", []))

    def delete(self, key: str) -> None:
        self.s3.delete_object(Bucket=self.bucket, Key=key)


def open_landing() -> Landing:
    kind = env("LANDING", "s3")
    if kind == "s3":
        return S3Landing(env("S3_BUCKET"))
    if kind == "local":
        return LocalLanding(DATA / "landing")
    raise SystemExit(f"LANDING is {kind!r}. It can be 's3' or 'local'.")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()
