"""Download one URL to a local file. Reports what happened; deciding what it means is policy.py's job."""

from __future__ import annotations

import http.client
import socket
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

USER_AGENT = "gh-events-platform/0.1 (hourly archive ingestion; 2 connections max)"
CHUNK = 1 << 20  # 1 MiB


@dataclass(frozen=True)
class FetchResult:
    status: int | None  # HTTP status, or None if no HTTP answer arrived (timeout, reset, DNS…)
    content_length: int | None = None  # what the server announced
    bytes_written: int = 0
    error: str | None = None
    retry_after: float | None = None  # seconds, from a Retry-After header (numeric form only)


def _retry_after(headers) -> float | None:
    value = headers.get("Retry-After") if headers else None
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None  # HTTP-date form: ignored, backoff applies


def fetch_to_file(url: str, dest: Path, timeout: float = 60.0) -> FetchResult:
    """Stream ``url`` into ``dest``. Never raises for network or HTTP problems.

    ``timeout`` applies to connecting and to each read (no bytes for that long), not the whole download.
    A 200 whose body breaks off mid-stream is reported with ``error`` set and ``status`` 200.
    """
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        response = urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as e:
        return FetchResult(status=e.code, error=f"HTTP {e.code}", retry_after=_retry_after(e.headers))
    except (urllib.error.URLError, socket.timeout, ConnectionError, http.client.HTTPException) as e:
        return FetchResult(status=None, error=f"{type(e).__name__}: {e}")

    with response:
        length = response.headers.get("Content-Length")
        content_length = int(length) if length is not None else None
        written = 0
        try:
            with dest.open("wb") as f:
                while chunk := response.read(CHUNK):
                    f.write(chunk)
                    written += len(chunk)
        except (socket.timeout, ConnectionError, http.client.HTTPException, OSError) as e:
            return FetchResult(
                status=response.status,
                content_length=content_length,
                bytes_written=written,
                error=f"body interrupted after {written} bytes: {type(e).__name__}: {e}",
            )
    return FetchResult(status=response.status, content_length=content_length, bytes_written=written)


def head_status(url: str, timeout: float = 30.0) -> int | None:
    """HTTP status of a HEAD request to ``url``, or None if no HTTP answer arrived. Never raises."""
    request = urllib.request.Request(url, method="HEAD", headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status
    except urllib.error.HTTPError as e:
        return e.code
    except (urllib.error.URLError, socket.timeout, ConnectionError, http.client.HTTPException):
        return None
