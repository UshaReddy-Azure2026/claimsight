#!/usr/bin/env bash
# Read-only checks that the Data Factory deployment landed correctly.
# Needs: SUBSCRIPTION_ID, RG, ADF_NAME, ENV (set by deploy.yml) and an az login.
set -euo pipefail
API="https://management.azure.com/subscriptions/${SUBSCRIPTION_ID}/resourceGroups/${RG}/providers/Microsoft.DataFactory/factories/${ADF_NAME}"
V="api-version=2018-06-01"
fail() { echo "FAIL: $*"; exit 1; }

expected_pipelines="pl_ingest_npi_providers pl_ingest_sql_members pl_ingest_vendor_claims pl_master_daily pl_transform_databricks"
actual=$(az rest --method get --url "${API}/pipelines?${V}" --query "value[].name" -o tsv | sort | tr '\n' ' ' | sed 's/ $//')
[[ "$actual" == "$expected_pipelines" ]] || fail "pipelines: expected [$expected_pipelines] got [$actual]"
echo "OK pipelines deployed: $actual"

dbw=$(az rest --method get --url "${API}/pipelines/pl_transform_databricks?${V}" \
  --query "properties.parameters.databricksWorkspaceUrl.defaultValue" -o tsv)
[[ "$dbw" == "$DATABRICKS_HOST" ]] || fail "transform pipeline points at $dbw, expected $DATABRICKS_HOST"
echo "OK transform pipeline points at this environment's Databricks ($dbw)"

state=$(az rest --method get --url "${API}/triggers/tr_daily_0600_ist?${V}" --query "properties.runtimeState" -o tsv)
[[ "$state" == "Started" ]] || fail "daily trigger is $state"
echo "OK daily trigger is Started"

url=$(az rest --method get --url "${API}/linkedservices/ls_adls?${V}" --query "properties.typeProperties.url" -o tsv)
[[ "$url" == *"stclaimsight${ENV}"* ]] || fail "ls_adls points at $url"
echo "OK ls_adls points at $url"
