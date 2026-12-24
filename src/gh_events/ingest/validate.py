"""Is this a complete GH Archive file? (ADR-0002, step 2)

One pass over the bytes: count them, hash them, and decompress every gzip member to the end so
the CRC32/size trailer is checked. A truncated file fails here even though its header looks fine.
"""

from __future__ import annotations

import hashlib
import zlib
from dataclasses import dataclass
from typing import BinaryIO

CHUNK = 1 << 20


class ValidationError(Exception):
    """The file is not a complete, non-empty gzip file."""


class EmptySourceError(ValidationError):
    """A complete, valid gzip with zero lines: the source served an empty hour (e.g. 2016-01-28T01).
    Not a transfer problem, so retrying cannot help (ADR-0005)."""


@dataclass(frozen=True)
class FileFacts:
    bytes: int
    line_count: int
    sha256: str


def validate_stream(f: BinaryIO, expected_bytes: int | None = None) -> FileFacts:
    """Validate a gzip stream; return its facts or raise ``ValidationError``.

    ``expected_bytes`` is the server's Content-Length; pass ``None`` when there is none
    (e.g. re-validating a file already in the raw zone).
    """
    sha = hashlib.sha256()
    total = 0
    newlines = 0
    last_byte = b""
    inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)  # 16+: expect a gzip header and trailer
    in_member = False

    try:
        while chunk := f.read(CHUNK):
            sha.update(chunk)
            total += len(chunk)
            data = chunk
            while data:
                in_member = True
                out = inflater.decompress(data)
                if out:
                    newlines += out.count(b"\n")
                    last_byte = out[-1:]
                if inflater.eof:  # member finished and its CRC checked; maybe another member follows
                    data = inflater.unused_data
                    inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    in_member = False
                else:
                    data = b""
    except zlib.error as e:
        raise ValidationError(f"corrupt gzip data: {e}") from e

    if expected_bytes is not None and total != expected_bytes:
        raise ValidationError(f"size mismatch: got {total} bytes, server announced {expected_bytes}")
    if total == 0:
        raise ValidationError("empty file")
    if in_member:
        raise ValidationError("truncated gzip: stream ended before the end of a member")

    lines = newlines + (1 if last_byte not in (b"", b"\n") else 0)  # last line may lack "\n"
    if lines == 0:
        raise EmptySourceError("valid gzip but no lines")
    return FileFacts(bytes=total, line_count=lines, sha256=sha.hexdigest())
