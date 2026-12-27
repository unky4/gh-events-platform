"""Gold: every dbt model is an asset (dagster-dbt), unpartitioned, run after silver changes (ADR-0019).

The dbt sources ``silver.<table>`` are the ``silver_day`` step's table assets, so lineage runs raw hour → mart. dbt's own
2-day lookback (ADR-0017) decides which days a routine run reprocesses; a backfill passes ``start_day``/``end_day``
as run config. dbt runs as a subprocess with its own Spark session, inside the ``spark`` pool, so it never overlaps
bronze or silver.
"""


import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from gh_events.orchestration.assets import RETRY, SILVER_TABLES
from gh_events.orchestration.resources import attempt_timeout
from gh_events.orchestration.settings import DBT_DIR, Settings

DBT_ATTEMPT_SECONDS = 60 * 60

# Run after silver changed, or once when a model/seed has never been built (seeds and dim_date have no silver
# input, so "silver changed" never selects them), and nothing upstream is still running. Missing silver days don't
# block gold: the history has gaps by nature, and the lookback reads whatever is there.
GOLD_READY = (
    (dg.AutomationCondition.any_deps_updated().since_last_handled()
     | dg.AutomationCondition.missing().newly_true())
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
    @dbt_assets(manifest=project.manifest_path, project=project, dagster_dbt_translator=Translator(),
                exclude="resource_type:unit_test", pool="spark", retry_policy=RETRY)
    def gold(context: dg.AssetExecutionContext, dbt: DbtCliResource, config: GoldConfig):
        args = ["build"]
        if config.start_day or config.end_day:
            args += ["--vars", json.dumps({"start_day": config.start_day, "end_day": config.end_day})]
        if config.full_refresh:
            args.append("--full-refresh")
        invocation = dbt.cli(args, context=context)
        with attempt_timeout(DBT_ATTEMPT_SECONDS, invocation.process.terminate, "dbt build"):
            yield from invocation.stream()

    dbt_exe = Path(sys.executable).with_name("dbt")  # the venv's dbt, whether or not the venv is on PATH
    return gold, DbtCliResource(project_dir=project, profiles_dir=str(DBT_DIR), target=settings.dbt_target,
                                dbt_executable=str(dbt_exe))
