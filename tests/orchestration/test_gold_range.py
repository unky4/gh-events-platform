"""Which silver days a routine gold run reprocesses (ADR-0021): read from the event log, no dbt needed."""

import dagster as dg

from gh_events.orchestration.assets import SILVER
from gh_events.orchestration.gold import changed_silver_days

from .conftest import report

FCT, DIM = dg.AssetKey(["fct_repo_daily_activity"]), dg.AssetKey(["dim_repo"])


def gold_ran(instance, *keys):
    for k in keys:
        instance.report_runless_asset_event(dg.AssetMaterialization(asset_key=k))


def test_never_built_gold_has_no_range(instance):
    report(instance, SILVER, ["2024-03-01"], outcome="published")
    assert changed_silver_days(instance, [FCT]) is None


def test_out_of_order_days_are_picked_up(instance):
    """The Break it case: days 4 and 5 publish after gold already holds 6 and 7."""
    report(instance, SILVER, ["2024-03-06", "2024-03-07"], outcome="published")
    gold_ran(instance, FCT, DIM)
    report(instance, SILVER, ["2024-03-04", "2024-03-05"], outcome="published")
    assert changed_silver_days(instance, [FCT, DIM]) == ("2024-03-04", "2024-03-05")


def test_unchanged_rechecks_are_ignored(instance):
    gold_ran(instance, FCT)
    report(instance, SILVER, ["2024-03-03"], outcome="unchanged")
    assert changed_silver_days(instance, [FCT]) is None
    report(instance, SILVER, ["2024-03-02"])  # adopted day: no outcome, counts as changed
    assert changed_silver_days(instance, [FCT]) == ("2024-03-02", "2024-03-02")


def test_model_that_missed_a_run_gets_the_older_changes(instance):
    gold_ran(instance, FCT, DIM)
    report(instance, SILVER, ["2024-03-01"], outcome="published")
    gold_ran(instance, FCT)  # DIM failed in that run
    report(instance, SILVER, ["2024-03-03"], outcome="published")
    assert changed_silver_days(instance, [FCT]) == ("2024-03-03", "2024-03-03")
    assert changed_silver_days(instance, [FCT, DIM]) == ("2024-03-01", "2024-03-03")
