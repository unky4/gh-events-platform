from datetime import UTC, timedelta

import pytest

from gh_events.silver import build, transform
from tests.bronze.conftest import event

from .conftest import DAY, H, comment_event, create_event, issues_event, pr_v1, pr_v2, push_v1, push_v2


def _utc(t):
    return t.replace(tzinfo=UTC)


# --- mapping (ADR-0011, ADR-0012) ------------------------------------------------------------------------


def test_every_type_and_version_maps_to_its_table(sl):
    t = H + timedelta(minutes=5)
    sl.lake.land(
        H,
        [
            push_v1(1, t, ["feat", "fix\n\nCo-Authored-By: Claude <noreply@anthropic.com>"]),
            push_v2(2, t),
            pr_v1(3, t),
            pr_v2(4, t),
            pr_v2(5, t, action="closed"),
            issues_event(6, t),
            issues_event(7, t, association=False),
            comment_event(8, t, is_pr=True, bot=True),
            comment_event(9, t, association=False),
            create_event(10, t),
            event(11, t, type="WatchEvent", payload={"action": "started"}),
        ],
    )
    sl.bronze()
    assert sl.run()["outcome"] == "published"

    ev = sl.rows("events")
    assert len(ev) == 11 and ev[0].event_type == "PushEvent" and ev[0].actor_login == "user1" and ev[0].repo_id == 11

    push = {r.event_id: r for r in sl.rows("push_events")}
    assert push[1001]._mapping_version == "v1" and push[1001].commit_count == 2 and push[1001].head_sha == "1h"
    assert push[1002]._mapping_version == "v2" and push[1002].commit_count is None and push[1002].push_id == 9002
    commits = sl.rows("push_commits", order="commit_position")
    assert [(c.event_id, c.commit_position, c.commit_sha) for c in commits] == [(1001, 1, "1c0"), (1001, 2, "1c1")]
    assert "Co-Authored-By: Claude" in commits[1].message and "author" not in commits[1].asDict()

    pr = {r.event_id: r for r in sl.rows("pull_request_events")}
    v1, v2, v2_closed = pr[1003], pr[1004], pr[1005]
    assert (v1._mapping_version, v1.is_merged, v1.merged_at_source, v1.head_ref) == (
        "v1",
        True,
        "payload",
        "claude/feature",
    )
    assert _utc(v1.merged_at) == t and _utc(v1.pr_created_at) == t - timedelta(hours=3) and v1.additions == 3
    assert (v2._mapping_version, v2.action, v2.is_merged, v2.merged_at_source) == ("v2", "merged", True, "event_time")
    assert _utc(v2.merged_at) == t and v2.title is None and v2.pr_id == 504
    assert v2_closed.is_merged is None and v2_closed.merged_at is None  # 2026 "closed": merged unknown, not false

    issues = {r.event_id: r for r in sl.rows("issues_events")}
    assert (issues[1006]._mapping_version, issues[1006].author_association) == ("v1", "NONE")
    assert (issues[1007]._mapping_version, issues[1007].author_association) == ("v2", None)
    comments = {r.event_id: r for r in sl.rows("issue_comment_events")}
    assert comments[1008].is_pull_request is True and comments[1008].comment_author_type == "Bot"
    assert comments[1009].is_pull_request is False and comments[1009]._mapping_version == "v2"
    assert sl.rows("create_events")[0].ref == "claude/fix-bug"
    assert {r.key: r.n for r in sl.audit("mapping_version") if r.table_name == "push_events"} == {"v1": 1, "v2": 1}


# --- dedup (ADR-0013) ------------------------------------------------------------------------------------


def test_duplicates_keep_the_first_copy_and_are_counted(sl):
    t = H + timedelta(minutes=1)
    dup = push_v2(1, t)
    sl.lake.land(H, [push_v2(9, t), dup, push_v2(2, t), dup])  # copy on lines 2 and 4
    sl.lake.land(H + timedelta(hours=1), [dup])  # and once more in the next file
    sl.bronze()
    sl.run()
    rows = sl.rows("events", "event_id = 1001")
    assert len(rows) == 1 and (_utc(rows[0]._source_hour), rows[0]._source_line) == (H, 2)
    assert len(sl.rows("push_events")) == 3
    assert sl.audit("duplicates_dropped")[0].n == 2 and sl.audit("conflicting_copies") == []


def test_conflicting_copies_are_flagged(sl):
    a, b = push_v2(1, H), push_v2(1, H)
    b["payload"]["head"] = "different"
    sl.lake.land(H, [a, b])
    sl.bronze()
    sl.run()
    assert sl.rows("push_events")[0].head_sha == "1h"  # still the first copy
    assert [(f.n, f.severity) for f in sl.audit("conflicting_copies")] == [(1, "warn")]


# --- re-runs (ADR-0013) ----------------------------------------------------------------------------------


def _content(sl):
    tables = [
        "events",
        "push_events",
        "push_commits",
        "pull_request_events",
        "issue_comment_events",
        "events_quarantine",
    ]
    return {t: sorted(tuple(r) for r in sl.rows(t, order="1")) for t in tables}


def test_rebuilding_a_day_three_times_gives_identical_rows(sl):
    t = H + timedelta(minutes=3)
    sl.lake.land(
        H, [push_v1(1, t, ["a", "b"]), pr_v1(2, t), pr_v2(3, t), comment_event(4, t), push_v1(1, t, ["a", "b"])]
    )
    sl.bronze()
    sl.run()
    first = _content(sl)
    sl.run()
    sl.bronze()  # bronze rebuilt: new _ingested_at, same raw → silver must not change
    sl.run()
    assert _content(sl) == first
    assert len(first["events"]) == 4


def test_plan_rebuilds_only_days_whose_bronze_input_changed(sl):
    d2 = H + timedelta(days=1)
    sl.lake.land(H, [push_v1(1, H)])
    sl.lake.land(d2, [push_v1(2, d2)])
    sl.bronze()
    assert build.plan(sl.spark, sl.silver) == [DAY, DAY + timedelta(days=1)]
    build.build(sl.spark, sl.silver, sl.contract)
    assert build.plan(sl.spark, sl.silver) == []
    sl.lake.land(H, [push_v2(1, H)])  # hour republished: different content, new SHA
    sl.bronze([H])
    assert build.plan(sl.spark, sl.silver) == [DAY]
    build.build(sl.spark, sl.silver, sl.contract)
    assert sl.rows("push_commits", "event_id = 1001") == []  # the day's old commits are gone, not left behind
    assert sl.rows("push_events", "event_id = 1001")[0]._mapping_version == "v2"
    assert len(sl.rows("push_commits")) == 1  # the other day untouched


def test_crash_before_events_is_published_leaves_the_day_stale(sl, monkeypatch):
    sl.lake.land(H, [push_v1(1, H)])
    sl.bronze()
    sl.run()
    sl.lake.land(H, [push_v1(1, H), push_v1(2, H)])
    sl.bronze([H])
    DataFrame = type(sl.spark.range(1))  # Spark 4's concrete (classic) DataFrame class
    original = DataFrame.writeTo

    def crash_on_events(self, table):  # the process dies just before publishing `events`
        if table.endswith(".events"):
            raise RuntimeError("killed")
        return original(self, table)

    monkeypatch.setattr(DataFrame, "writeTo", crash_on_events)
    with pytest.raises(RuntimeError, match="killed"):
        sl.run()
    monkeypatch.undo()
    assert len(sl.rows("push_events")) == 2 and len(sl.rows("events")) == 1  # half published...
    assert build.plan(sl.spark, sl.silver) == [DAY]  # ...and therefore stale
    build.build(sl.spark, sl.silver, sl.contract)
    assert len(sl.rows("events")) == 2 and build.plan(sl.spark, sl.silver) == []


# --- drift and quarantine (ADR-0012) ---------------------------------------------------------------------


def test_unknown_type_shape_action_and_type_mismatch_are_reported_not_lost(sl):
    t = H + timedelta(minutes=2)
    odd_shape = event(
        3, t, type="PullRequestEvent", payload={"action": "opened", "number": 3, "pull_request": {"url": "u"}}
    )
    bad_type = pr_v1(4, t, id="not-a-number")
    bad_time = pr_v1(5, t, merged_at="yesterday")
    sl.lake.land(
        H,
        [
            pr_v1(1, t),
            event(2, t, type="SponsorshipEvent", payload={"action": "created"}),
            odd_shape,
            bad_type,
            bad_time,
            pr_v1(6, t, action="edited"),
        ],
    )
    sl.bronze()
    assert sl.run()["outcome"] == "published"  # no crash
    assert len(sl.rows("events")) == 6  # nothing lost
    pr = {r.event_id: r for r in sl.rows("pull_request_events")}
    assert [pr[i]._mapping_version for i in (1001, 1003, 1004, 1005, 1006)] == [
        "v1",
        "unknown",
        "unknown",
        "unknown",
        "v1",
    ]
    assert pr[1004].action is None and pr[1004].event_id == 1004  # kept, payload columns NULL
    found = {(f.check_name, f.key): (f.n, f.severity) for f in sl.audit() if f.severity != "info"}
    assert found[("unknown_event_type", "SponsorshipEvent")] == (1, "warn")
    assert found[("unknown_shape", None)][0] == 1
    assert found[("type_mismatch", None)][0] == 2
    assert found[("unknown_action", "edited")][0] == 1
    assert all(sev in ("warn", "error") for _, sev in found.values())


def test_uncastable_event_id_is_quarantined_with_file_and_line(sl):
    sl.lake.land(H, [push_v2(1, H), event(2, H, id="abc", type="PushEvent", payload={"head": "x"})])
    sl.bronze()
    sl.run()
    q = sl.rows("events_quarantine", order="1")
    assert [(r.id, r.reason, _utc(r._source_hour), r._source_line) for r in q] == [("abc", "uncastable event_id", H, 2)]
    assert len(sl.rows("events")) == 1


def test_null_rate_jump_and_new_payload_keys_against_the_baseline(sl):
    d1, d2 = H, H + timedelta(days=1)
    sl.lake.land(d1, [pr_v1(i, d1) for i in range(10, 15)])  # ids 1010…: 1010 and 1020 are in the 1-in-10 path sample
    with_new_key = [pr_v1(i, d2, title=None) for i in range(20, 25)]
    for e in with_new_key:
        e["payload"]["review_summary"] = {"approved": 1}
    sl.lake.land(d2, with_new_key)
    sl.bronze()
    sl.run(DAY)
    sl.run(DAY + timedelta(days=1))
    jumps = sl.audit("null_rate_jump")
    assert [(j.key, j.severity) for j in jumps] == [("title", "warn")]
    assert {f.key for f in sl.audit("new_path")} == {
        "PullRequestEvent.review_summary",
        "PullRequestEvent.review_summary.approved",
    }


# --- invariants block publishing (ADR-0012) --------------------------------------------------------------


def test_failed_invariant_publishes_nothing(sl, monkeypatch):
    sl.lake.land(H, [push_v2(1, H), push_v2(2, H)])
    sl.bronze()
    sl.run()
    sl.lake.land(H, [push_v2(1, H), push_v2(2, H), push_v2(3, H)])
    sl.bronze([H])
    real_events = transform.events
    monkeypatch.setattr(transform, "events", lambda s: real_events(s).where("event_id <> 1003"))  # a bug drops a row
    with pytest.raises(build.DayFailed, match="rows_add_up"):
        sl.run()
    assert len(sl.rows("events")) == 2 and len(sl.rows("push_events")) == 2  # previous state intact
    run = sl.spark.sql(f"SELECT outcome FROM {sl.silver.table('runs')} ORDER BY finished_at DESC LIMIT 1").first()
    assert run.outcome == "blocked"
    assert {f.check_name for f in sl.audit() if f.severity == "blocking"} >= {"rows_add_up", "rows_match_events"}


def test_bronze_without_line_numbers_is_refused(sl):
    sl.lake.land(H, [push_v2(1, H)])
    sl.bronze()
    sl.spark.sql(f"UPDATE {sl.lake.bronze.events} SET _source_line = NULL")
    with pytest.raises(build.DayFailed, match="no _source_line"):
        sl.run()
