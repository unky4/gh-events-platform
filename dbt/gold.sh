#!/usr/bin/env bash
# Run dbt for the gold layer against a target lakehouse (ADR-0015).
#   ./gold.sh dev  build --vars '{start_day: 2024-03-13, end_day: 2024-03-16}'
#   ./gold.sh prod build
#   ./gold.sh dev-refresh     # re-copy the real catalog into the dev lakehouse (drops dev gold tables)
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(dirname "$here")"
prod_lakehouse="${GH_LAKEHOUSE:-/media/Storage_HDD/Post_Doc/GH_archive/lakehouse}"
dev_lakehouse="$repo/data/dev-lakehouse"
export GH_SPARK_TMP="${GH_SPARK_TMP:-$repo/data/spark-tmp}"   # never /tmp: the OS disk is nearly full
export DO_NOT_TRACK=1

target="${1:?usage: gold.sh dev|prod|dev-refresh [dbt args]}"; shift
case "$target" in
  dev)  export GH_DBT_LAKEHOUSE="$dev_lakehouse" ;;
  prod) export GH_DBT_LAKEHOUSE="$prod_lakehouse" ;;
  dev-refresh)
    mkdir -p "$dev_lakehouse/warehouse"
    rm -rf "$dev_lakehouse/warehouse/gold" "$dev_lakehouse/catalog.db"
    sqlite3 "$prod_lakehouse/catalog.db" ".backup '$dev_lakehouse/catalog.db'"   # consistent copy of a live file
    echo "dev catalog refreshed from $prod_lakehouse"; exit 0 ;;
  *) echo "unknown target: $target" >&2; exit 2 ;;
esac
cd "$here"
exec "$repo/.venv/bin/dbt" "$@" --target "$target" --profiles-dir "$here"
