"""Classification of the per-hour reconciliation (ADR-0022), without Spark."""

from datetime import UTC, datetime

from gh_events.dq.reconciliation import DayFacts, HourCounts, Previous, classify

H = datetime(2024, 3, 14, 5, tzinfo=UTC)
SHA = "a" * 64


def ok_hour(**kw):
    base = dict(
        hour=H,
        raw_status="done",
        raw_sha256=SHA,
        raw_lines=10,
        bronze_rows=9,
        bronze_quarantined=1,
        bronze_sha256=SHA,
        silver_rows=9,
        silver_sha256=SHA,
    )
    return HourCounts(**{**base, **kw})


PUBLISHED = {H.date(): DayFacts(published=True, bronze_rows=9, silver_rows=9, duplicates_dropped=0)}


def one(c, days=PUBLISHED, prev=None):
    return classify([c], days, {H: prev} if prev else {})[H]


def test_everything_adds_up():
    assert one(ok_hour()).status == "ok"


def test_r1_lost_bronze_rows_is_a_mismatch_with_one_repair():
    v = one(ok_hour(bronze_rows=7))
    assert v.status == "mismatch" and v.repair and v.rebuild_attempts == 1 and "R1" in v.detail


def test_mismatch_after_a_rebuild_is_untrusted_and_emailed_once():
    v = one(ok_hour(bronze_rows=7), prev=Previous("mismatch", 1))
    assert v.status == "untrusted_after_rebuild" and v.newly_untrusted and not v.repair
    again = one(ok_hour(bronze_rows=7), prev=Previous("untrusted_after_rebuild", 1))
    assert again.status == "untrusted_after_rebuild" and not again.newly_untrusted and not again.repair


def test_fixed_after_the_rebuild_resets_attempts():
    v = one(ok_hour(), prev=Previous("mismatch", 1))
    assert v.status == "ok" and v.rebuild_attempts == 0


def test_republished_raw_file_is_stale_not_a_mismatch():
    v = one(ok_hour(raw_sha256="b" * 64))
    assert v.status == "stale" and not v.repair


def test_silver_deleted_for_a_published_day_is_a_mismatch():
    days = {H.date(): DayFacts(published=True, bronze_rows=9, silver_rows=0, duplicates_dropped=0)}
    assert one(ok_hour(silver_rows=0, silver_sha256=None), days).status == "mismatch"


def test_silver_not_built_yet_is_stale():
    assert one(ok_hour(silver_rows=0, silver_sha256=None), days={}).status == "stale"


def test_missing_at_source_and_pending():
    assert one(HourCounts(hour=H, raw_status="missing")).status == "missing_at_source"
    assert one(HourCounts(hour=H, raw_status="absent")).status == "pending"
    assert one(HourCounts(hour=H, raw_status="quarantined", bronze_rows=5, bronze_sha256=SHA)).status == "stale"


def test_day_equation_catches_what_hours_cannot():
    # every hour looks fine, but the day lost two rows that the audit doesn't explain as duplicates
    days = {H.date(): DayFacts(published=True, bronze_rows=9, silver_rows=7, duplicates_dropped=0)}
    v = one(ok_hour(), days)
    assert v.status == "mismatch" and "duplicates dropped" in v.detail


def test_duplicates_dropped_make_the_day_add_up():
    days = {H.date(): DayFacts(published=True, bronze_rows=9, silver_rows=8, duplicates_dropped=1)}
    assert one(ok_hour(silver_rows=8), days).status == "ok"


def test_silver_with_more_rows_than_bronze_is_a_mismatch():
    assert one(ok_hour(silver_rows=12)).status == "mismatch"


def test_day_gap_points_at_the_hour_that_lost_rows():
    h2 = H.replace(hour=6)
    lost = ok_hour(silver_rows=5)  # dropped 4, with no duplicates to explain it
    fine = ok_hour(hour=h2)
    days = {H.date(): DayFacts(published=True, bronze_rows=18, silver_rows=14, duplicates_dropped=0)}
    v = classify([lost, fine], days, {})
    assert v[H].status == "mismatch" and v[h2].status == "ok"
