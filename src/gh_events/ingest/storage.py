"""Storage for the raw zone and the manifest (ADR-0002, ADR-0003).

Keys are relative paths such as ``raw/gharchive/date=2024-03-14/hour=05/2024-03-14-5.json.gz``.
Two implementations with the same methods: ``LocalStorage`` (a directory) and ``S3Storage`` (a bucket, ADR-0030), where
write-once is a ``PutObject`` with ``If-None-Match: *`` (the bucket policy also refuses any raw upload without it,
ADR-0032). ``open_storage(root)`` picks one from the root: ``s3://bucket[/prefix]`` or a local path.
"""

from __future__ import annotations

import os
import tempfile
import time
import uuid
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import timedelta
from pathlib import Path
from typing import BinaryIO, Protocol

TMP_DIR = "_tmp"


class AlreadyExistsError(FileExistsError):
    """A write-once key already holds a file."""


class Storage(Protocol):
    def exists(self, key: str) -> bool: ...
    def list_keys(self, prefix: str) -> Iterator[str]: ...
    def open_read(self, key: str) -> BinaryIO: ...
    def read_bytes(self, key: str) -> bytes | None: ...
    def write_bytes(self, key: str, data: bytes) -> None: ...
    def temp_file(self) -> AbstractContextManager[Path]: ...
    def put_once(self, src: Path, key: str) -> None: ...
    def sweep_stale_temp(self, older_than: timedelta) -> int: ...
    def move_once(self, key: str, dest_key: str) -> None: ...
    def delete_keys(self, keys: list[str]) -> None: ...


class LocalStorage:
    """A directory on a local disk. Temp files live under ``<root>/_tmp`` (same filesystem)."""

    def __init__(self, root: str | Path):
        self.root = Path(root)

    def path(self, key: str) -> Path:
        return self.root / key

    def exists(self, key: str) -> bool:
        return self.path(key).is_file()

    def list_keys(self, prefix: str) -> Iterator[str]:
        base = self.path(prefix)
        if not base.exists():
            return
        for p in sorted(base.rglob("*")):
            if p.is_file():
                yield p.relative_to(self.root).as_posix()

    def open_read(self, key: str) -> BinaryIO:
        return self.path(key).open("rb")

    def read_bytes(self, key: str) -> bytes | None:
        try:
            return self.path(key).read_bytes()
        except FileNotFoundError:
            return None

    def write_bytes(self, key: str, data: bytes) -> None:
        """Atomic overwrite (temp + ``os.replace``). For mutable state such as manifest records."""
        dest = self.path(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        with self.temp_file() as tmp:
            with tmp.open("wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, dest)

    @contextmanager
    def temp_file(self) -> Iterator[Path]:
        """A fresh temp path on the same filesystem as the raw zone; removed on exit if still there."""
        tmp_dir = self.root / TMP_DIR
        tmp_dir.mkdir(parents=True, exist_ok=True)
        tmp = tmp_dir / f"{uuid.uuid4().hex}.part"
        try:
            yield tmp
        finally:
            tmp.unlink(missing_ok=True)

    def move_once(self, key: str, dest_key: str) -> None:
        """Move a file to a new key without overwriting anything there (used for quarantine)."""
        src, dest = self.path(key), self.path(dest_key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(src, dest)
        except FileExistsError as e:
            raise AlreadyExistsError(dest_key) from e
        src.unlink()

    def delete_keys(self, keys: list[str]) -> None:
        """For mutable outputs only (old serving exports). Never called on raw: raw is immutable (ADR-0002)."""
        for k in keys:
            self.path(k).unlink(missing_ok=True)

    def sweep_stale_temp(self, older_than: timedelta) -> int:
        """Delete temp files nobody has written to for ``older_than``; return how many.

        ``finally`` cleanup does not run on kill -9, power loss or the OOM killer, so abandoned
        ``.part`` files accumulate. Only *stale* files are removed (by last-modified time): a download
        in progress keeps its file fresh, so overlapping runs never delete each other's work.
        """
        tmp_dir = self.root / TMP_DIR
        if not tmp_dir.exists():
            return 0
        cutoff = time.time() - older_than.total_seconds()
        removed = 0
        for p in tmp_dir.iterdir():
            try:
                if p.is_file() and p.stat().st_mtime < cutoff:
                    p.unlink()
                    removed += 1
            except FileNotFoundError:
                pass  # another run cleaned it first
        return removed

    def put_once(self, src: Path, key: str) -> None:
        """Publish ``src`` at ``key`` atomically, refusing to overwrite (write-once, ADR-0002).

        ``os.link`` fails if the destination exists, unlike ``rename``, which silently replaces it.
        """
        dest = self.path(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        with src.open("rb") as f:
            os.fsync(f.fileno())  # bytes are on disk before the file becomes visible
        try:
            os.link(src, dest)
        except FileExistsError as e:
            raise AlreadyExistsError(key) from e
        src.unlink()


def is_s3(root: str | Path) -> bool:
    return str(root).startswith("s3://")


def join(root: str | Path, *parts: str) -> str | Path:
    """``root / part / …`` for a local path, or the same joined with ``/`` for an ``s3://`` URI (Path would mangle it)."""
    if is_s3(root):
        return "/".join([str(root).rstrip("/"), *parts])
    return Path(root).joinpath(*parts)


def open_storage(root: str | Path) -> Storage:
    return S3Storage(str(root)) if is_s3(root) else LocalStorage(root)


class S3Storage:
    """A bucket (optionally a prefix in it), ``s3://bucket[/prefix]``. Credentials come from the environment: the
    task role in the cloud, ``aws login`` on a laptop. Needs the ``cloud`` extra (boto3).

    S3 has no rename, so a temp file is a local file (the container's disk) that ``put_once`` uploads in one
    ``PutObject``. Hourly files are far below the 5 GB single-PUT limit; a single PUT is also what the bucket policy's
    ``If-None-Match`` condition needs (ADR-0032).
    """

    def __init__(self, root: str, client=None):
        if not is_s3(root):
            raise ValueError(f"not an s3:// root: {root!r}")
        bucket, _, prefix = root[len("s3://") :].partition("/")
        self.bucket, self.prefix = bucket, prefix.strip("/")
        if client is None:
            import boto3  # only the cloud needs it

            client = boto3.client("s3")
        self.s3 = client
        self._tmp_dir = Path(tempfile.gettempdir()) / "gh-events-tmp"

    def _key(self, key: str) -> str:
        return f"{self.prefix}/{key}" if self.prefix else key

    def _rel(self, full: str) -> str:
        return full[len(self.prefix) + 1 :] if self.prefix else full

    def _missing(self, e) -> bool:
        return e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound")

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.s3.head_object(Bucket=self.bucket, Key=self._key(key))
            return True
        except ClientError as e:
            if self._missing(e):
                return False
            raise

    def list_keys(self, prefix: str) -> Iterator[str]:
        pages = self.s3.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=self._key(prefix))
        keys = [o["Key"] for page in pages for o in page.get("Contents", [])]
        for k in sorted(keys):  # same order as LocalStorage
            yield self._rel(k)

    def open_read(self, key: str) -> BinaryIO:
        return self.s3.get_object(Bucket=self.bucket, Key=self._key(key))["Body"]

    def read_bytes(self, key: str) -> bytes | None:
        from botocore.exceptions import ClientError

        try:
            return self.s3.get_object(Bucket=self.bucket, Key=self._key(key))["Body"].read()
        except ClientError as e:
            if self._missing(e):
                return None
            raise

    def write_bytes(self, key: str, data: bytes) -> None:
        """Overwrite (a single PUT is atomic on S3: readers see the old or the new object, never a mix)."""
        self.s3.put_object(Bucket=self.bucket, Key=self._key(key), Body=data)

    @contextmanager
    def temp_file(self) -> Iterator[Path]:
        self._tmp_dir.mkdir(parents=True, exist_ok=True)
        tmp = self._tmp_dir / f"{uuid.uuid4().hex}.part"
        try:
            yield tmp
        finally:
            tmp.unlink(missing_ok=True)

    def put_once(self, src: Path, key: str) -> None:
        from botocore.exceptions import ClientError

        try:
            with src.open("rb") as f:
                self.s3.put_object(Bucket=self.bucket, Key=self._key(key), Body=f, IfNoneMatch="*")
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("PreconditionFailed", "412"):
                raise AlreadyExistsError(key) from e
            raise
        src.unlink()

    def move_once(self, key: str, dest_key: str) -> None:
        """Copy without overwriting, then delete the source. A manual (human) command: job roles can't delete raw."""
        from botocore.exceptions import ClientError

        try:
            self.s3.copy_object(
                Bucket=self.bucket,
                Key=self._key(dest_key),
                IfNoneMatch="*",
                CopySource={"Bucket": self.bucket, "Key": self._key(key)},
            )
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("PreconditionFailed", "412"):
                raise AlreadyExistsError(dest_key) from e
            raise
        self.s3.delete_object(Bucket=self.bucket, Key=self._key(key))

    def delete_keys(self, keys: list[str]) -> None:
        """For mutable outputs only (old serving exports); job roles can't delete raw anyway (ADR-0032)."""
        for i in range(0, len(keys), 1000):
            batch = [{"Key": self._key(k)} for k in keys[i : i + 1000]]
            self.s3.delete_objects(Bucket=self.bucket, Delete={"Objects": batch, "Quiet": True})

    def sweep_stale_temp(self, older_than: timedelta) -> int:
        """Temp files are local to this container and die with it; sweep only those (same rule as LocalStorage)."""
        if not self._tmp_dir.exists():
            return 0
        cutoff = time.time() - older_than.total_seconds()
        removed = 0
        for p in self._tmp_dir.iterdir():
            try:
                if p.is_file() and p.stat().st_mtime < cutoff:
                    p.unlink()
                    removed += 1
            except FileNotFoundError:
                pass
        return removed
