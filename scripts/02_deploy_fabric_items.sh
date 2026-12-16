#!/usr/bin/env bash
# Publishes the notebooks, the dbt job and the master pipeline in fabric/ to the workspace with the Fabric CLI.
# Item IDs are looked up at deploy time and substituted for placeholders, so none are committed.
# Prereq: scripts/01_create_fabric_items.sh has run (.env exists), `fab` is logged in, and two connections
# exist (created once in the Fabric UI, Manage connections and gateways); put their IDs in .env:
#   GITHUB_CONNECTION_ID  GitHub connection holding the PAT, used by the dbt job to read the project
#   DBT_CONNECTION_ID     "dbt job" connection, used by the pipeline's dbt job activity
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
: "${GITHUB_CONNECTION_ID:?set GITHUB_CONNECTION_ID in .env}"
: "${DBT_CONNECTION_ID:?set DBT_CONNECTION_ID in .env}"
WS="$FABRIC_WORKSPACE.Workspace"
BRONZE_NB=DE_NB_100_BRONZE_FSAIngest; SILVER_NB=DE_NB_200_SILVER_FSAFlatten
DBT_JOB=DE_DBT_300_FSA
PIPELINE=DF_PL_000_MASTER_FSAEndToEnd
NB_DIR=Engineering.Folder/Notebooks.Folder; PL_DIR=Engineering.Folder/Pipelines.Folder

for f in Engineering Engineering/Notebooks Engineering/Pipelines; do
  [ "$(fab exists "$WS/${f//\//.Folder/}.Folder")" = "true" ] || fab mkdir "$WS/${f//\//.Folder/}.Folder"
done

deploy() { # folder/name.Type  local_dir
  [ "$(fab exists "$WS/$1")" = "true" ] || fab mkdir "$WS/$1"
  fab import "$WS/$1" -i "$2" -f
}

deploy "$NB_DIR/$BRONZE_NB.Notebook" "fabric/Engineering/Notebooks/$BRONZE_NB.Notebook"
deploy "$NB_DIR/$SILVER_NB.Notebook" "fabric/Engineering/Notebooks/$SILVER_NB.Notebook"

tmp=$(mktemp -d)

# dbt job first: the pipeline refers to it by ID.
cp -r "fabric/Engineering/Pipelines/$DBT_JOB.DataBuildToolJob" "$tmp/"
sed -i \
  -e "s/__GITHUB_CONNECTION_ID__/$GITHUB_CONNECTION_ID/" \
  -e "s/__WORKSPACE_ID__/$FABRIC_WORKSPACE_ID/" \
  -e "s/__WAREHOUSE_ID__/$(fab get "$WS/Storage.Folder/$GOLD_WAREHOUSE.Warehouse" -q id)/" \
  -e "s/__WAREHOUSE_ENDPOINT__/$WAREHOUSE_SQL_ENDPOINT/" \
  "$tmp/$DBT_JOB.DataBuildToolJob/dbt-content.json"
deploy "$PL_DIR/$DBT_JOB.DataBuildToolJob" "$tmp/$DBT_JOB.DataBuildToolJob"

cp -r "fabric/Engineering/Pipelines/$PIPELINE.DataPipeline" "$tmp/"
sed -i \
  -e "s/__WORKSPACE_ID__/$FABRIC_WORKSPACE_ID/g" \
  -e "s/__BRONZE_NOTEBOOK_ID__/$(fab get "$WS/$NB_DIR/$BRONZE_NB.Notebook" -q id)/" \
  -e "s/__SILVER_NOTEBOOK_ID__/$(fab get "$WS/$NB_DIR/$SILVER_NB.Notebook" -q id)/" \
  -e "s/__DBT_JOB_ID__/$(fab get "$WS/$PL_DIR/$DBT_JOB.DataBuildToolJob" -q id)/" \
  -e "s/__DBT_CONNECTION_ID__/$DBT_CONNECTION_ID/" \
  "$tmp/$PIPELINE.DataPipeline/pipeline-content.json"
deploy "$PL_DIR/$PIPELINE.DataPipeline" "$tmp/$PIPELINE.DataPipeline"
rm -rf "$tmp"
