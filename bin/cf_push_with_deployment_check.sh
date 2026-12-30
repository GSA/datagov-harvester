#!/usr/bin/env bash

set -uo pipefail

if [[ $# -lt 2 ]]; then
  echo "Usage: cf_push_with_deployment_check.sh <app> <cf command and args...>" >&2
  exit 2
fi

app_name=$1
shift

log_file=$(mktemp)
trap 'rm -f "$log_file"' EXIT

"$@" 2>&1 | tee "$log_file"
status=${PIPESTATUS[0]}

if [[ "$status" -eq 0 ]]; then
  exit 0
fi

if ! grep -Fq "Process not found" "$log_file"; then
  exit "$status"
fi

echo "cf push returned 'Process not found'; checking latest deployment status for $app_name..."

app_guid=$(cf app "$app_name" --guid) || {
  echo "Could not verify deployment status for $app_name: unable to get app GUID." >&2
  exit "$status"
}

deployment_status=""
for attempt in {1..12}; do
  deployment_json=$(cf curl "/v3/deployments?app_guids=${app_guid}&order_by=-created_at&per_page=1") || {
    echo "Could not verify deployment status for $app_name: unable to list deployments." >&2
    exit "$status"
  }

  deployment_status=$(printf '%s' "$deployment_json" | python3 -c '
import json
import sys

deployments = json.load(sys.stdin).get("resources", [])
if not deployments:
    print("")
else:
    status = deployments[0].get("status", "")
    print(status.get("value", "") if isinstance(status, dict) else status or "")
')
  parse_status=$?

  if [[ "$parse_status" -ne 0 ]]; then
    echo "Could not verify deployment status for $app_name: invalid deployment response." >&2
    exit "$status"
  fi

  if [[ "$deployment_status" == "DEPLOYED" ]]; then
    echo "Ignoring cf push error: $app_name deployment status is DEPLOYED."
    exit 0
  fi

  echo "Latest deployment status for $app_name is ${deployment_status:-unknown}; waiting before retry..."
  if [[ "$attempt" -lt 12 ]]; then
    sleep 10
  fi
done

echo "cf push failed and $app_name deployment status is ${deployment_status:-unknown}." >&2
exit "$status"
