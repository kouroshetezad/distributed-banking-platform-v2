#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/common.sh"

WANT=("$@")
want() {
  [ "${#WANT[@]}" -eq 0 ] && return 0
  for w in "${WANT[@]}"; do [ "$w" = "$1" ] && return 0; done
  return 1
}

declare -a RESULTS
run_one() {
  local num="$1" name="$2" cmd="$3"
  if ! want "$num"; then return 0; fi
  printf '\n\n################################################################\n'
  printf '# Experiment %s: %s\n' "$num" "$name"
  printf '################################################################\n'
  settle_cluster
  if bash -c "$cmd"; then
    RESULTS+=("PASS  experiment ${num}: ${name}")
  else
    RESULTS+=("FAIL  experiment ${num}: ${name}")
  fi
}

settle_cluster() {
  local ns="${NAMESPACE:-bank}"
  for _ in $(seq 1 60); do
    local busy=0
    for d in $(kubectl get deploy -n "$ns" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
      kubectl rollout status -n "$ns" "deployment/$d" --timeout=1s >/dev/null 2>&1 || busy=1
    done
    [ "$busy" = "0" ] && break
    sleep 3
  done
  for d in $(kubectl get deploy -n "$ns" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
    kubectl rollout status -n "$ns" "deployment/$d" --timeout=120s >/dev/null 2>&1
  done
  for s in $(kubectl get statefulset -n "$ns" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
    kubectl rollout status -n "$ns" "statefulset/$s" --timeout=120s >/dev/null 2>&1
  done
  for _ in $(seq 1 40); do
    [ -n "$(balance_cents A0001)" ] && break
    sleep 2
  done
  local last="" same=0
  for _ in $(seq 1 40); do
    local now
    now="$(registry_topology | python3 -c \
      "import json,sys
try:
    t=json.load(sys.stdin).get('topology',{})
    print(','.join(f\"{k}:{v.get('epoch')}:{v.get('primary')}\" for k,v in sorted(t.items())))
except Exception:
    print('')" 2>/dev/null)"
    if [ -n "$now" ] && [ "$now" = "$last" ]; then
      same=$((same + 1))
      [ "$same" -ge 2 ] && break
    else
      same=0
    fi
    last="$now"
    sleep 3
  done
  return 0
}

run_one 1 "application Pod failure"     "bash '$HERE/experiment1_app_pod_failure.sh'"
run_one 2 "primary database failure"    "bash '$HERE/experiment2_primary_db_failure.sh'"
run_one 3 "concurrent transactions"     "python3 '$HERE/experiment3_concurrent_transactions.py'"
run_one 4 "coordinator interruption"    "bash '$HERE/experiment4_coordinator_interruption.sh'"
run_one 5 "autoscaling under load"      "bash '$HERE/experiment5_autoscaling.sh'"
run_one 6 "rolling update under load"   "bash '$HERE/experiment6_rolling_update.sh'"
run_one 7 "repeated client requests"    "python3 '$HERE/experiment7_repeated_requests.py'"

printf '\n\n================================================================\n'
printf 'Assignment 3 experiment summary\n'
printf '================================================================\n'
for line in "${RESULTS[@]}"; do printf '  %s\n' "$line"; done
printf '================================================================\n'
for line in "${RESULTS[@]}"; do
  case "$line" in FAIL*) exit 1 ;; esac
done
exit 0
