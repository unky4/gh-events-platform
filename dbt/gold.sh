#!/usr/bin/env bash
# Run dbt for the gold layer against a target lakehouse (ADR-0015).
#   ./gold.sh dev  build --vars '{start_day: 2024-03-13, end_day: 2024-03-16}'
#   ./gold.sh prod build
#   GH_DBT_WAREHOUSE=s3://<data-bucket>/lakehouse/warehouse ./gold.sh cloud build   # Glue catalog (ADR-0030)
#   ./gold.sh dev-refresh     # re-point dev bronze/silver at the live prod metadata (keeps dev gold)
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
  cloud) : "${GH_DBT_WAREHOUSE:?set GH_DBT_WAREHOUSE (s3://<data-bucket>/lakehouse/warehouse)}" ;;
  dev-refresh)
    # The dev catalog points at prod's bronze/silver metadata files. Prod prunes old metadata after
    # each commit, so a copied catalog goes stale within a few pipeline commits. Re-point the
    # non-gold tables at prod's current metadata; dev gold tables are kept.
    # Full reset instead: rm -rf data/dev-lakehouse, then run this again.
    mkdir -p "$dev_lakehouse/warehouse"
    if [[ ! -f "$dev_lakehouse/catalog.db" ]]; then
      sqlite3 "$prod_lakehouse/catalog.db" ".backup '$dev_lakehouse/catalog.db'"   # consistent copy of a live file
      echo "dev catalog created from $prod_lakehouse (upgrade happens on first dbt run: V1)"; exit 0
    fi
    sqlite3 "$dev_lakehouse/catalog.db" <<SQL
attach 'file:$prod_lakehouse/catalog.db?mode=ro' as prod;
begin;
insert or replace into main.iceberg_tables
  (catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type)
  select catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, 'TABLE'
  from prod.iceberg_tables where table_namespace in ('bronze', 'silver');
commit;
SQL
    echo "dev bronze/silver pointers synced from $prod_lakehouse; dev gold kept"; exit 0 ;;
  *) echo "unknown target: $target" >&2; exit 2 ;;
esac
cd "$here"
exec "$repo/.venv/bin/dbt" "$@" --target "$target" --profiles-dir "$here"
