"""Gold: every dbt model is an asset (dagster-dbt), unpartitioned, run after silver changes (ADR-0019).

The dbt sources ``silver.<table>`` are the ``silver_day`` step's table assets, so lineage runs raw hour → mart. Which
days a run reprocesses (ADR-0021): the silver days that changed since gold last ran, as read from Dagster's event log;
dbt's own 2-day lookback (ADR-0017) only when none did; a backfill passes ``start_day``/``end_day`` as run config. dbt runs as a subprocess with its own Spark session, inside the ``spark`` pool, so it never overlaps
bronze or silver.
"""

import json
import os
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from gh_events.orchestration.assets import RETRY, SILVER, SILVER_TABLES
from gh_events.orchestration.resources import attempt_timeout
from gh_events.orchestration.settings import DBT_DIR, Settings

DBT_ATTEMPT_SECONDS = 60 * 60

# Run after silver changed, or once when a model/seed has never been built (seeds and dim_date have no silver
# input, so "silver changed" never selects them), and nothing upstream is still running. Missing silver days don't
# block gold: the history has gaps by nature, and the lookback reads whatever is there.
GOLD_READY = (
    (dg.AutomationCondition.any_deps_updated().since_last_handled() | dg.AutomationCondition.missing().newly_true())
    & ~dg.AutomationCondition.any_deps_in_progress()
    & ~dg.AutomationCondition.in_progress()
).with_label("gold_ready")


class Translator(DagsterDbtTranslator):
    def get_asset_spec(self, manifest: Mapping[str, Any], unique_id: str, project: DbtProject | None) -> dg.AssetSpec:
        spec = super().get_asset_spec(manifest, unique_id, project)
        props = self.get_resource_props(manifest, unique_id)
        if props["resource_type"] == "source" and props["source_name"] == "silver":
            assert props["name"] in SILVER_TABLES, f"dbt source silver.{props['name']} is not a silver table"
            return spec.replace_attributes(key=dg.AssetKey(["silver", props["name"]]))
        return spec.replace_attributes(group_name="gold", automation_condition=GOLD_READY)


class GoldConfig(dg.Config):
    """Backfill range for dbt (ADR-0017). Empty: the routine lookback window."""

    start_day: str | None = None
    end_day: str | None = None
    full_refresh: bool = False


def _latest_storage_id(instance: dg.DagsterInstance, key: dg.AssetKey) -> int | None:
    records = instance.fetch_materializations(key, limit=1).records
    return records[0].storage_id if records else None


def changed_silver_days(instance: dg.DagsterInstance, gold_keys: Iterable[dg.AssetKey]) -> tuple[str, str] | None:
    """The silver days that changed since the selected gold models last materialised, as one inclusive range (ADR-0021).

    "Since" is the oldest of the selected models' latest materialisations, so a model that failed last time gets the
    changes it missed. Models never built are left out: their first build is a full build anyway. A silver day
    counts as changed unless its step said ``outcome=unchanged`` (an adopted day has no outcome: it counts).
    Relies on the ``spark`` pool: silver never materialises while a gold run is reading it.
    """
    built = [sid for sid in (_latest_storage_id(instance, k) for k in gold_keys) if sid is not None]
    if not built:
        return None
    days, cursor = set(), None
    while True:
        page = instance.fetch_materializations(
            dg.AssetRecordsFilter(asset_key=SILVER, after_storage_id=min(built)),
            limit=1000,
            cursor=cursor,
            ascending=True,
        )
        for r in page.records:
            mat = r.asset_materialization
            outcome = mat.metadata.get("outcome")
            if mat.partition and getattr(outcome, "value", outcome) != "unchanged":
                days.add(mat.partition)
        if not page.has_more:
            break
        cursor = page.cursor
    return (min(days), max(days)) if days else None


def dbt_env(settings: Settings) -> None:
    """What profiles.yml reads: the lakehouse to write gold into and Spark's scratch space (never /tmp)."""
    os.environ["GH_DBT_LAKEHOUSE"] = str(settings.root / "lakehouse")
    os.environ.setdefault("GH_SPARK_TMP", str(settings.spark_tmp))
    os.environ.setdefault("DO_NOT_TRACK", "1")


def build_gold(settings: Settings) -> tuple[dg.AssetsDefinition, DbtCliResource] | None:
    """The dbt assets and their resource, or None if dbt hasn't been parsed yet (``orchestrate.sh`` parses first)."""
    dbt_env(settings)
    project = DbtProject(project_dir=DBT_DIR, profiles_dir=DBT_DIR, target=settings.dbt_target)
    if not project.manifest_path.exists():
        return None

    # Unit tests run in CI, not here (ADR-0017): on a fresh lakehouse dbt runs them before the model's first build,
    # and they fail because the relation doesn't exist yet.
    @dbt_assets(
        manifest=project.manifest_path,
        project=project,
        dagster_dbt_translator=Translator(),
        exclude="resource_type:unit_test",
        pool="spark",
        retry_policy=RETRY,
    )
    def gold(context: dg.AssetExecutionContext, dbt: DbtCliResource, config: GoldConfig):
        args = ["build"]
        start, end = config.start_day, config.end_day
        if not (start or end) and not config.full_refresh:
            changed = changed_silver_days(context.instance, context.selected_asset_keys)
            if changed:
                start, end = changed
                context.log.info(f"silver changed on {start} … {end} since gold last ran: dbt reprocesses that range")
        if start or end:
            args += ["--vars", json.dumps({"start_day": start, "end_day": end or start})]
        if config.full_refresh:
            args.append("--full-refresh")
        invocation = dbt.cli(args, context=context)
        with attempt_timeout(DBT_ATTEMPT_SECONDS, invocation.process.terminate, "dbt build"):
            yield from invocation.stream()

    dbt_exe = Path(sys.executable).with_name("dbt")  # the venv's dbt, whether or not the venv is on PATH
    return gold, DbtCliResource(
        project_dir=project, profiles_dir=str(DBT_DIR), target=settings.dbt_target, dbt_executable=str(dbt_exe)
    )
