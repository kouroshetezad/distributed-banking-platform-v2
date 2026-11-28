#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/common.sh"
require_gateway

step "Experiment 1: application Pod failure"

BEFORE_A0001="$(balance_cents A0001)"
TOTAL_BEFORE="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
DEP="$(api POST /deposit "{\"account\":\"A0001\",\"amount_cents\":1234,\"request_id\":\"exp1-before-$(date +%s%N)\"}")"
check_eq "$(field "$DEP" status)" success "deposit before the kill is acknowledged"
AFTER_DEP="$(balance_cents A0001)"
check_eq "$AFTER_DEP" "$((BEFORE_A0001 + 1234))" "A0001 reflects the deposit"

SERVED_BY="$(field "$DEP" frontend_instance)"
say "  killing application replica: ${SERVED_BY}"
kubectl delete pod -n "$NAMESPACE" "$SERVED_BY" --grace-period=0 --force >/dev/null 2>&1
check_eq "$?" "0" "kubectl delete of the serving replica succeeded"

sleep 3
POST="$(balance_json A0001)"
check_eq "$(field "$POST" status)" success "the platform still answers after the Pod kill"
NEW_SERVER="$(field "$POST" frontend_instance)"
if [ "$NEW_SERVER" != "$SERVED_BY" ]; then
  check 1 "traffic moved to another replica ($SERVED_BY -> $NEW_SERVER)"
else
  check 0 "traffic is still pinned to the dead replica"
fi
check_eq "$(field "$POST" balance_cents)" "$AFTER_DEP" "the acknowledged deposit survived the Pod kill"

say "  waiting for the self-healer to restore replicas"
for _ in $(seq 1 20); do
  READY="$(kubectl get deploy -n "$NAMESPACE" shard-a-app -o jsonpath='{.status.readyReplicas}' 2>/dev/null)"
  [ "${READY:-0}" -ge 2 ] && break
  sleep 3
done
check_eq "${READY:-0}" "2" "self-healer restored shard-a-app to 2 ready replicas"

TOTAL_AFTER="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
if [ -n "$TOTAL_BEFORE" ] && [ -n "$TOTAL_AFTER" ]; then
  check_eq "$TOTAL_AFTER" "$((TOTAL_BEFORE + 1234))" "total money is conserved (+1234c)"
else
  say "  (skipping total-conservation check: /audit/total unavailable on this build)"
fi

finish "Experiment 1 (application Pod failure)"
