#!/usr/bin/env bash
# Integration test for the ingestion pipeline (test environment only):
# drop a known file in vendor-drop, run pl_ingest_vendor_claims, check it reached landing and was archived.
set -euo pipefail
API="https://management.azure.com/subscriptions/${SUBSCRIPTION_ID}/resourceGroups/${RG}/providers/Microsoft.DataFactory/factories/${ADF_NAME}"
V="api-version=2018-06-01"
RUN_DATE="itest-${GITHUB_RUN_ID:-local}"
FILE="itest_claims_${GITHUB_RUN_ID:-local}.csv"
fail() { echo "FAIL: $*"; exit 1; }

cleanup() {
  az storage fs directory delete -f landing -n "claims/${RUN_DATE}" --account-name "$STORAGE" --auth-mode login -y >/dev/null 2>&1 || true
  az storage fs directory delete -f vendor-drop -n "archive/${RUN_DATE}" --account-name "$STORAGE" --auth-mode login -y >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "Uploading fixture as vendor-drop/claims/${FILE}"
az storage fs file upload -f vendor-drop -p "claims/${FILE}" -s src/claimsight/fixtures/claims.csv \
  --account-name "$STORAGE" --auth-mode login --overwrite -o none

run_id=$(az rest --method post --url "${API}/pipelines/pl_ingest_vendor_claims/createRun?${V}" \
  --body "{\"runDate\": \"${RUN_DATE}\"}" --query runId -o tsv)
echo "Started pipeline run $run_id"

for i in $(seq 1 40); do
  status=$(az rest --method get --url "${API}/pipelineruns/${run_id}?${V}" --query status -o tsv)
  echo "  [$i] $status"
  case "$status" in
    Succeeded) break ;;
    Failed|Cancelled) az rest --method get --url "${API}/pipelineruns/${run_id}?${V}" --query message -o tsv; fail "pipeline $status" ;;
  esac
  sleep 15
done
[[ "$status" == "Succeeded" ]] || fail "pipeline did not finish in time"

az storage fs file show -f landing -p "claims/${RUN_DATE}/${FILE}" --account-name "$STORAGE" --auth-mode login -o none \
  || fail "file not found in landing/claims/${RUN_DATE}/"
echo "OK file copied to landing"
az storage fs file show -f vendor-drop -p "archive/${RUN_DATE}/${FILE}" --account-name "$STORAGE" --auth-mode login -o none \
  || fail "file not archived"
echo "OK file archived"
if az storage fs file show -f vendor-drop -p "claims/${FILE}" --account-name "$STORAGE" --auth-mode login -o none 2>/dev/null; then
  fail "original file was not removed from vendor-drop"
fi
echo "OK original removed from vendor-drop"
