#!/usr/bin/env bash
# Creates the Fabric items in an existing workspace via the Fabric CLI, then writes .env.
# Prereq: `fab auth login` against the target tenant. Idempotent: skips items that exist.
set -euo pipefail
WS="${FABRIC_WORKSPACE:-dbt-demo}.Workspace"
BRONZE=DE_LH_100_BRONZE_FSA; SILVER=DE_LH_200_SILVER_FSA; GOLD=DW_WH_300_GOLD_FSA

make() { # path [params]
  if [ "$(fab exists "$WS/$1")" = "true" ]; then echo "exists: $1"; else fab mkdir "$WS/$1" ${2:+-P "$2"}; fi
}
make "Storage.Folder"
make "Storage.Folder/$BRONZE.Lakehouse"
make "Storage.Folder/$SILVER.Lakehouse" enableSchemas=true
make "Storage.Folder/$GOLD.Warehouse"

cat > .env <<ENV
FABRIC_WORKSPACE=${WS%.Workspace}
FABRIC_WORKSPACE_ID=$(fab get "$WS" -q id)
BRONZE_LAKEHOUSE=$BRONZE
SILVER_LAKEHOUSE=$SILVER
GOLD_WAREHOUSE=$GOLD
WAREHOUSE_SQL_ENDPOINT=$(fab get "$WS/Storage.Folder/$GOLD.Warehouse" -q properties.connectionString)
ENV
echo "wrote .env"
