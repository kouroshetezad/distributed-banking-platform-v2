#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/common.sh"
require_gateway

DEPLOY="${DEPLOY:-gateway}"
step "Experiment 6: rolling update under load (${DEPLOY})"

TOTAL_BEFORE="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
REV_BEFORE="$(kubectl get deploy -n "$NAMESPACE" "$DEPLOY" -o jsonpath='{.metadata.annotations.deployment\.kubernetes\.io/revision}' 2>/dev/null)"
say "  current revision: ${REV_BEFORE:-1}"

say "  starting background traffic against the gateway"
LOGFILE="$(mktemp)"
ERRFILE="$(mktemp)"
(
  END=$(( $(date +%s) + 40 ))
  OK=0; BAD=0
  while [ "$(date +%s)" -lt "$END" ]; do
    RID="exp6-$(date +%s%N)"
    R="$(api POST /deposit "{\"account\":\"A0009\",\"amount_cents\":1,\"request_id\":\"$RID\"}")"
    tries=0
    while [ "$(field "$R" error)" = "unknown_outcome" ] && [ "$tries" -lt 5 ]; do
      tries=$((tries + 1))
      sleep 0.2
      R="$(api POST /deposit "{\"account\":\"A0009\",\"amount_cents\":1,\"request_id\":\"$RID\"}")"
    done
    if [ "$(field "$R" status)" = "success" ]; then OK=$((OK+1)); else BAD=$((BAD+1)); echo "$R" >> "$ERRFILE"; fi
  done
  echo "$OK $BAD" > "$LOGFILE"
) &
TRAFFIC_PID=$!

kubectl -n "$NAMESPACE" set env "deployment/${DEPLOY}" \
  ROLLOUT_MARKER="$(date +%s)" >/dev/null 2>&1
check_eq "$?" "0" "rolling update triggered on ${DEPLOY}"

ROLLOUT_OK=0
for _ in $(seq 1 30); do
  if kubectl rollout status -n "$NAMESPACE" "deployment/${DEPLOY}" --timeout=5s >/dev/null 2>&1; then
    ROLLOUT_OK=1; break
  fi
  if ! curl -s -m 5 "${GATEWAY}/health" >/dev/null 2>&1; then
    say "  (transient health gap during rollout)"
  fi
  sleep 2
done
check_eq "$ROLLOUT_OK" "1" "the rolling update completed"

REV_AFTER="$(kubectl get deploy -n "$NAMESPACE" "$DEPLOY" -o jsonpath='{.metadata.annotations.deployment\.kubernetes\.io/revision}' 2>/dev/null)"
if [ -n "$REV_AFTER" ] && [ "${REV_AFTER:-0}" -gt "${REV_BEFORE:-0}" ]; then
  check 1 "the Deployment advanced to revision ${REV_AFTER}"
else
  check 0 "the Deployment revision did not advance (before ${REV_BEFORE:-?}, after ${REV_AFTER:-?})"
fi

wait "$TRAFFIC_PID" 2>/dev/null
read -r OK BAD < "$LOGFILE" 2>/dev/null || { OK=0; BAD=0; }
say "  traffic during rollout: ${OK} succeeded, ${BAD} failed"
if [ "${BAD:-0}" -gt 0 ] && [ -s "$ERRFILE" ]; then
  say "  sample of failed replies:"
  head -3 "$ERRFILE" | sed 's/^/    /'
fi
rm -f "$LOGFILE" "$ERRFILE"
check_eq "$BAD" "0" "every request during the rolling update succeeded"
if [ "${OK:-0}" -gt 0 ]; then check 1 "the platform served ${OK} requests during the update"; fi

kubectl rollout undo -n "$NAMESPACE" "deployment/${DEPLOY}" >/dev/null 2>&1
undo_rc=$?
check_eq "$undo_rc" "0" "rollback issued"
UNDO_OK=0
for _ in $(seq 1 30); do
  if kubectl rollout status -n "$NAMESPACE" "deployment/${DEPLOY}" --timeout=5s >/dev/null 2>&1; then
    UNDO_OK=1; break
  fi
  sleep 2
done
check_eq "$UNDO_OK" "1" "the rollback completed"
POST="$(api GET '/account?account=A0009')"
check_eq "$(field "$POST" status)" "success" "the platform serves after the rollback"

TOTAL_AFTER="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
if [ -n "$TOTAL_BEFORE" ] && [ -n "$TOTAL_AFTER" ]; then
  check_eq "$TOTAL_AFTER" "$((TOTAL_BEFORE + OK))" "money conserved across the update+rollback (+${OK}c)"
fi

finish "Experiment 6 (rolling update under load)"
