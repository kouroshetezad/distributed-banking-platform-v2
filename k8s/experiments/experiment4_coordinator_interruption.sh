#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/common.sh"
require_gateway

step "Experiment 4: coordinator interruption"

SRC=A0001
DST=A1500
SRC_SHARD=A
DST_SHARD=B

TOTAL_BEFORE="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
SRC_BEFORE="$(balance_cents "$SRC")"
DST_BEFORE="$(balance_cents "$DST")"
PAIR_BEFORE="$((SRC_BEFORE + DST_BEFORE))"

TXID_FILE="$(mktemp)"
(
  api POST /transfer "{\"account\":\"${SRC}\",\"to\":\"${DST}\",\"amount\":13.00,\"request_id\":\"exp4-inflight-$(date +%s%N)\"}" \
    > "$TXID_FILE" 2>&1
) &
CLIENT_PID=$!

sleep 0.3
say "  killing coordinator-0 mid-transfer"
kubectl delete pod -n "$NAMESPACE" coordinator-0 --grace-period=0 --force >/dev/null 2>&1
check_eq "$?" "0" "coordinator Pod deletion issued"

wait "$CLIENT_PID" 2>/dev/null
CLIENT_REPLY="$(cat "$TXID_FILE" 2>/dev/null)"
rm -f "$TXID_FILE"

say "  waiting for a new coordinator Pod"
READY=""
for _ in $(seq 1 30); do
  READY="$(kubectl get pod -n "$NAMESPACE" coordinator-0 \
    -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null)"
  [ "$READY" = "True" ] && break
  sleep 2
done
check_eq "${READY:-}" "True" "the coordinator recovered and is ready again"

sleep 3
SRC_AFTER="$(balance_cents "$SRC")"
DST_AFTER="$(balance_cents "$DST")"
PAIR_AFTER="$((SRC_AFTER + DST_AFTER))"
check_eq "$PAIR_AFTER" "$PAIR_BEFORE" "the cross-shard pair's money is conserved"
if [ "$PAIR_AFTER" != "$PAIR_BEFORE" ]; then
  say "  !! PARTIAL APPLICATION: src ${SRC_BEFORE}->${SRC_AFTER}, dst ${DST_BEFORE}->${DST_AFTER}"
fi

MOVED=$((SRC_BEFORE - SRC_AFTER))
RECEIVED=$((DST_AFTER - DST_BEFORE))
if [ "$MOVED" = "$RECEIVED" ]; then
  check 1 "the transfer was all-or-nothing (moved ${MOVED}c, received ${RECEIVED}c)"
else
  check 0 "the transfer was partial (moved ${MOVED}c, received ${RECEIVED}c)"
fi

STATUS="$(field "$CLIENT_REPLY" status)"
if [ "$STATUS" = "success" ]; then
  check 1 "the client received a definite success for the in-flight transfer"
elif [ -n "$STATUS" ]; then
  check 1 "the client received a definite failure (${STATUS}), not an unknown outcome"
else
  check 0 "the client received no usable answer"
fi

FRESH_RID="exp4-fresh-$(date +%s%N)"
FRESH="$(api POST /transfer "{\"account\":\"${SRC}\",\"to\":\"${DST}\",\"amount\":7.00,\"request_id\":\"${FRESH_RID}\"}")"
for _ in 1 2 3 4; do
  case "$(field "$FRESH" error)" in
    coordinator_unavailable|unknown_outcome)
      sleep 2
      FRESH="$(api POST /transfer "{\"account\":\"${SRC}\",\"to\":\"${DST}\",\"amount\":7.00,\"request_id\":\"${FRESH_RID}\"}")"
      ;;
    *) break ;;
  esac
done
check_eq "$(field "$FRESH" status)" success "a fresh cross-shard transfer succeeds after recovery"
check_eq "$(field "$FRESH" mode)" "cross_shard" "the fresh transfer really was cross-shard"

TOTAL_AFTER="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
if [ -n "$TOTAL_BEFORE" ] && [ -n "$TOTAL_AFTER" ]; then
  check_eq "$TOTAL_AFTER" "$TOTAL_BEFORE" "the platform total is unchanged by the transfer churn"
fi

finish "Experiment 4 (coordinator interruption)"
