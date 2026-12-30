import pytest

from gh_events.ingest.storage import AlreadyExistsError


def test_put_once_publishes_and_refuses_to_overwrite(storage):
    with storage.temp_file() as tmp:
        tmp.write_bytes(b"first")
        storage.put_once(tmp, "raw/x/file.gz")
    with storage.temp_file() as tmp:
        tmp.write_bytes(b"second")
        with pytest.raises(AlreadyExistsError):
            storage.put_once(tmp, "raw/x/file.gz")
    assert storage.read_bytes("raw/x/file.gz") == b"first"


def test_temp_files_are_cleaned_up(storage):
    with storage.temp_file() as tmp:
        tmp.write_bytes(b"partial")
    assert not tmp.exists()


def test_write_bytes_overwrites_atomically(storage):
    storage.write_bytes("manifest/a.json", b"1")
    storage.write_bytes("manifest/a.json", b"2")
    assert storage.read_bytes("manifest/a.json") == b"2"
    assert list(storage.list_keys("manifest/")) == ["manifest/a.json"]


@pytest.mark.local_only
def test_sweep_removes_only_stale_temp_files(storage):
    """Break it #1: kill -9 skips `finally`, leaving .part files behind."""
    import os
    import time
    from datetime import timedelta

    tmp_dir = storage.root / "_tmp"
    tmp_dir.mkdir(parents=True)
    abandoned, in_progress = tmp_dir / "old.part", tmp_dir / "fresh.part"
    abandoned.write_bytes(b"x")
    in_progress.write_bytes(b"y")
    three_hours_ago = time.time() - 3 * 3600
    os.utime(abandoned, (three_hours_ago, three_hours_ago))

    assert storage.sweep_stale_temp(timedelta(hours=2)) == 1
    assert not abandoned.exists() and in_progress.exists()


def test_s3_root_and_prefix_are_parsed():
    from gh_events.ingest.storage import S3Storage, join, open_storage

    s3 = S3Storage("s3://bucket/some/prefix/", client=object())
    assert (s3.bucket, s3._key("raw/a.gz")) == ("bucket", "some/prefix/raw/a.gz")
    assert s3._rel("some/prefix/raw/a.gz") == "raw/a.gz"
    assert join("s3://b/", "lakehouse", "warehouse") == "s3://b/lakehouse/warehouse"
    assert type(open_storage("data/lake")).__name__ == "LocalStorage"
