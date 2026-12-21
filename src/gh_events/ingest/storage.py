"""Storage for the raw zone and the manifest (ADR-0002, ADR-0003).

Keys are relative paths such as ``raw/gharchive/date=2024-03-14/hour=05/2024-03-14-5.json.gz``.
Only a local implementation exists for now; a GCS implementation with the same methods comes in
Module 7 (write-once there is an upload with ``ifGenerationMatch=0``).
"""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Iterator
from datetime import timedelta
from contextlib import AbstractContextManager, contextmanager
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
