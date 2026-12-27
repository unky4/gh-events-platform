#!/usr/bin/env bash
# Start the Dagster orchestrator (web UI + daemon) for one environment (ADR-0018).
#   orchestration/orchestrate.sh prod              # the real lake ($GH_LAKE_ROOT, default the HDD root)
#   orchestration/orchestrate.sh dev               # a small lake on the SSD: data/dev-orch (GH_ORCH_START/END bound it)
#   orchestration/orchestrate.sh prod adopt        # one-off: record the lake's existing state in Dagster (no re-run)
#   orchestration/orchestrate.sh prod backfill 2017-03-01 2017-03-07   # rebuild days: bronze + silver, queued
#   orchestration/orchestrate.sh prod gold 2017-03-01 2017-03-07       # then dbt once over that range (ADR-0017)
#   orchestration/orchestrate.sh prod dq [full]    # reconciliation now: changed + unsettled days, or every hour (ADR-0022)
# backfill, gold and dq queue runs in the running orchestrator (start it with `dev` first); they don't run here.
# Runs while the PC is on; after a gap, the raw sensor catches up from the manifest (no replay of missed ticks).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(dirname "$here")"
env="${1:?usage: orchestrate.sh dev|prod [adopt | backfill FROM TO | gold FROM TO | dq [full]]}"; action="${2:-dev}"

if [[ -f "$repo/.env" ]]; then set -a; source "$repo/.env"; set +a; fi   # SMTP settings for alerts (git-ignored)
case "$env" in
  prod) export GH_EVENTS_ROOT="${GH_LAKE_ROOT:-/media/Storage_HDD/Post_Doc/GH_archive}"; export GH_DBT_TARGET=prod ;;
  dev)  export GH_EVENTS_ROOT="$repo/data/dev-orch"; export GH_DBT_TARGET=dev
        export GH_ORCH_START="${GH_ORCH_START:-2015-01-01T00}" GH_ORCH_END="${GH_ORCH_END:-2015-01-03T23}" ;;
  *) echo "unknown environment: $env" >&2; exit 2 ;;
esac
export DAGSTER_HOME="$repo/data/dagster_home/$env"
export GH_BRONZE_SPARK_TMP="$repo/data/spark-tmp" GH_SPARK_TMP="$repo/data/spark-tmp"   # never /tmp (OS disk)
export TMPDIR="$repo/data/tmp" DO_NOT_TRACK=1
mkdir -p "$DAGSTER_HOME" "$TMPDIR"
cp "$here/dagster.yaml" "$DAGSTER_HOME/dagster.yaml"
bin="$repo/.venv/bin"
cd "$repo"

# dagster-dbt reads dbt's manifest: parse once per start (seconds; no Spark needed).
GH_DBT_LAKEHOUSE="$GH_EVENTS_ROOT/lakehouse" "$bin/dbt" parse --project-dir dbt --profiles-dir dbt --target "$GH_DBT_TARGET" -q

"$bin/dagster" instance concurrency set ingest 2 >/dev/null   # pool limits live in the instance DB
"$bin/dagster" instance concurrency set spark 1 >/dev/null

case "$action" in
  dev)   exec "$bin/dagster" dev -m gh_events.orchestration.definitions ;;
  adopt) exec "$bin/dagster" job execute -m gh_events.orchestration.definitions -j reconcile_job -c "$here/adopt.yaml" ;;
  backfill) exec "$bin/dagster" job backfill -m gh_events.orchestration.definitions -j lakehouse_days \
              --from "${3:?FROM day}" --to "${4:?TO day}" --noprompt ;;
  gold)  exec "$bin/dagster" job launch -m gh_events.orchestration.definitions -j gold_job --config-json \
              "{\"ops\": {\"gold\": {\"config\": {\"start_day\": \"${3:?FROM day}\", \"end_day\": \"${4:?TO day}\"}}}}" ;;
  dq)    full=$([[ "${3:-}" == full ]] && echo true || echo false)
         exec "$bin/dagster" job launch -m gh_events.orchestration.definitions -j dq_job --config-json \
              "{\"ops\": {\"dq__reconciliation_hourly\": {\"config\": {\"full\": $full}}}}" ;;
  *) echo "unknown action: $action" >&2; exit 2 ;;
esac
