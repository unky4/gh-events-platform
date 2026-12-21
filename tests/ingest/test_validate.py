import gzip
import io

import pytest

from gh_events.ingest.validate import ValidationError, validate_stream

from .conftest import make_gz


def check(data: bytes, expected=None):
    return validate_stream(io.BytesIO(data), expected)


def test_valid_file_reports_bytes_lines_and_hash():
    data = make_gz(5)
    facts = check(data, len(data))
    assert facts.bytes == len(data)
    assert facts.line_count == 5
    assert len(facts.sha256) == 64


def test_last_line_without_newline_is_counted():
    assert check(gzip.compress(b'{"a":1}\n{"a":2}')).line_count == 2


def test_multi_member_gzip_is_read_to_the_end():
    assert check(make_gz(2) + make_gz(3)).line_count == 5


def test_truncated_file_is_rejected_even_though_the_header_is_fine():
    data = make_gz(1000)
    with pytest.raises(ValidationError, match="truncated"):
        check(data[: len(data) // 2])


def test_flipped_byte_fails_the_crc():
    data = bytearray(make_gz(1000))
    data[-6] ^= 0xFF  # inside the CRC32/size trailer
    with pytest.raises(ValidationError):
        check(bytes(data))


def test_size_mismatch_with_content_length():
    data = make_gz(3)
    with pytest.raises(ValidationError, match="size mismatch"):
        check(data, len(data) + 10)


def test_empty_file_and_empty_gzip_are_rejected():
    with pytest.raises(ValidationError, match="empty"):
        check(b"")
    with pytest.raises(ValidationError, match="no lines"):
        check(gzip.compress(b""))


def test_not_gzip_at_all():
    with pytest.raises(ValidationError, match="corrupt"):
        check(b"<html>rate limited</html>")
