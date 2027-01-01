"""Shared fixtures: a temp storage root, tiny gzip files and a scripted fake HTTP client."""

from __future__ import annotations

import gzip
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import pytest

from gh_events.ingest.http import FetchResult
from gh_events.ingest.storage import LocalStorage, S3Storage


def utc(y, m, d, h=0, minute=0):
    return datetime(y, m, d, h, minute, tzinfo=UTC)


def make_gz(n_lines: int = 3) -> bytes:
    lines = [json.dumps({"id": str(i), "type": "PushEvent"}) for i in range(n_lines)]
    return gzip.compress(("\n".join(lines) + "\n").encode())


@dataclass
class Reply:
    """One scripted HTTP answer. ``body`` is written to the destination; ``length`` overrides Content-Length."""

    status: int | None = 200
    body: bytes = b""
    error: str | None = None
    length: int | None = None
    retry_after: float | None = None


@dataclass
class FakeFetch:
    """Replies per URL, in order; the last reply repeats. Records every call."""

    script: dict[str, list[Reply]] = field(default_factory=dict)
    default: Reply = field(default_factory=lambda: Reply(status=404, error="HTTP 404"))
    calls: list[str] = field(default_factory=list)

    def __call__(self, url: str, dest: Path) -> FetchResult:
        self.calls.append(url)
        replies = self.script.get(url, [self.default])
        reply = replies.pop(0) if len(replies) > 1 else replies[0]
        if reply.status == 200:
            dest.write_bytes(reply.body)
        return FetchResult(
            status=reply.status,
            content_length=reply.length
            if reply.length is not None
            else (len(reply.body) if reply.status == 200 else None),
            bytes_written=len(reply.body),
            error=reply.error,
            retry_after=reply.retry_after,
        )


@pytest.fixture(params=["local", "s3"])
def storage(request, tmp_path):
    """Every ingest test runs twice: on a local directory and on S3 (ADR-0030), the S3 one faked by moto."""
    if request.param == "local":
        yield LocalStorage(tmp_path / "lake")
        return
    if request.node.get_closest_marker("local_only"):
        pytest.skip("simulates damage (deleted or edited files) through the local filesystem")
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")
    with moto.mock_aws():
        client = boto3.client("s3", region_name="eu-west-2")
        client.create_bucket(Bucket="test-bucket", CreateBucketConfiguration={"LocationConstraint": "eu-west-2"})
        s3 = S3Storage("s3://test-bucket/lake", client=client)
        s3._tmp_dir = tmp_path / "s3-tmp"
        yield s3


@pytest.fixture(autouse=True)
def no_live_probe(monkeypatch):
    """Tests never touch the live source: a breaker that forgets to inject a probe fails loudly."""

    def refuse(url):
        raise AssertionError(f"test tried a live HEAD request to {url}; inject a probe")

    monkeypatch.setattr("gh_events.ingest.run.head_status", refuse)
