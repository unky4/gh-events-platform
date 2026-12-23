import json

import pytest

from gh_events.bronze.parse import LineCountMismatch, parse_raw_hour

from .conftest import NOW, event, utc

H = utc(2024, 3, 14, 5)


def parse(lake, lines, expected=None):
    rec = lake.land(H, lines)
    return parse_raw_hour(lake.raw_path(H), H, rec.sha256, NOW, rec.line_count if expected is None else expected)


def test_envelope_is_typed_and_lineage_added(lake):
    p = parse(lake, [event(1, utc(2024, 3, 14, 5, 7))])
    row = p.rows.to_pylist()[0]
    assert row["id"] == "1001" and row["type"] == "PushEvent" and row["public"] is True
    assert row["created_at"] == utc(2024, 3, 14, 5, 7)
    assert row["actor"]["id"] == 1 and row["actor"]["login"] == "user1"
    assert row["repo"] == {"id": 11, "name": "o/r1", "url": "u"}
    assert row["org"] is None  # absent → NULL, not quarantined
    assert json.loads(row["payload"]) == {"ref": "refs/heads/main", "size": 1}
    assert row["_rescued"] is None
    assert row["_source_hour"] == H and row["_source_sha256"] == lake.raw[H].sha256 and row["_ingested_at"] == NOW


def test_2015_actor_without_display_login_is_null(lake):
    e = event(1, utc(2015, 1, 1))
    del e["actor"]["display_login"]
    row = parse(lake, [e]).rows.to_pylist()[0]
    assert row["actor"]["display_login"] is None and row["actor"]["login"] == "user1"


def test_unknown_keys_are_rescued_not_dropped(lake):
    e = event(1, utc(2024, 3, 14, 5), actor_type="bot")
    e["repo"]["visibility"] = "public"
    p = parse(lake, [e, event(2, utc(2024, 3, 14, 5))])
    rescued = [r["_rescued"] for r in p.rows.to_pylist()]
    assert json.loads(rescued[0]) == {"actor_type": "bot", "repo": {"visibility": "public"}}
    assert rescued[1] is None
    assert p.rescued_count == 1


def test_bad_lines_are_quarantined_with_a_reason(lake):
    no_time = event(3, utc(2024, 3, 14, 5))
    del no_time["created_at"]
    bad_actor = event(4, utc(2024, 3, 14, 5))
    bad_actor["actor"]["id"] = "not-a-number"
    null_org = event(5, utc(2024, 3, 14, 5), org=None)
    p = parse(lake, [event(1, utc(2024, 3, 14, 5)), "{not json", no_time, bad_actor, null_org])
    reasons = sorted(p.quarantined.column("reason").to_pylist())
    assert reasons == ["invalid JSON", "missing created_at", "uncastable actor.id"]
    assert sorted(p.rows.column("id").to_pylist()) == ["1001", "1005"]  # a JSON-null org is just NULL
    assert p.line_count == 5
    assert "{not json" in p.quarantined.column("line").to_pylist()


def test_line_count_must_match_the_raw_manifest(lake):
    with pytest.raises(LineCountMismatch):
        parse(lake, [event(1, utc(2024, 3, 14, 5))], expected=2)
