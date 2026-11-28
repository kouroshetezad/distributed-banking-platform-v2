#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/common.sh"
require_gateway

SHARD="${1:-A}"
SHARD_LC="$(printf '%s' "$SHARD" | tr '[:upper:]' '[:lower:]')"
DB0="shard-${SHARD_LC}-db-0"
DB1="shard-${SHARD_LC}-db-1"
RUN_TAG="$(date +%s%N)"
if [ "$SHARD_LC" = "b" ]; then
  ACCOUNT="A$(( 1200 + RUN_TAG % 700 ))"
else
  ACCOUNT="A$(printf '%04d' $(( 200 + RUN_TAG % 700 )))"
fi

step "Experiment 2: primary database failure (shard ${SHARD})"

OLD_PRIMARY="$(primary_of "$SHARD")"
say "  registry says primary is: ${OLD_PRIMARY}"
if [ "$(printf '%s' "$OLD_PRIMARY" | grep -c "$DB0")" = "1" ]; then
  OLD_PRIMARY_SHORT="$DB0"; NEW_PRIMARY_SHORT="$DB1"
elif [ "$(printf '%s' "$OLD_PRIMARY" | grep -c "$DB1")" = "1" ]; then
  OLD_PRIMARY_SHORT="$DB1"; NEW_PRIMARY_SHORT="$DB0"
else
  say "  could not identify the current primary from the registry; aborting"
  exit 2
fi
check 1 "shard ${SHARD} currently has ${OLD_PRIMARY_SHORT} as primary"
say "  expecting failover from ${OLD_PRIMARY_SHORT} to ${NEW_PRIMARY_SHORT}"
EPOCH_BEFORE="$(registry_topology | python3 -c "import json,sys;print(json.load(sys.stdin)['topology'].get('$SHARD',{}).get('epoch',0))" 2>/dev/null)"

BEFORE="$(balance_cents "$ACCOUNT")"
DEP="$(api POST /deposit "{\"account\":\"${ACCOUNT}\",\"amount_cents\":7777,\"request_id\":\"exp2-before-$(date +%s%N)\"}")"
check_eq "$(field "$DEP" status)" success "deposit before the failure is acknowledged"
EXPECTED="$((BEFORE + 7777))"
DEP_BALANCE="$(field "$DEP" balance_cents)"
[ -n "$DEP_BALANCE" ] && EXPECTED="$DEP_BALANCE"
check_eq "$(balance_cents "$ACCOUNT")" "$EXPECTED" "${ACCOUNT} reflects the deposit"

sleep 2
STANDBY_STATUS="$(member_status "$NEW_PRIMARY_SHORT")"
STANDBY_LAG="$(field "$STANDBY_STATUS" lag)"
check_eq "$STANDBY_LAG" "0" "the standby (${NEW_PRIMARY_SHORT}) is fully caught up before the kill"

say "  killing primary ${OLD_PRIMARY_SHORT} (sustained) ..."
DOWN_FOR=12
DOWN_SINCE=""
KILL_DEADLINE=$(( $(date +%s) + 90 ))
while [ "$(date +%s)" -lt "$KILL_DEADLINE" ]; do
  kubectl delete pod -n "$NAMESPACE" "$OLD_PRIMARY_SHORT" --grace-period=0 --force >/dev/null 2>&1
  if [ -z "$(kubectl get pod -n "$NAMESPACE" "$OLD_PRIMARY_SHORT" --no-headers 2>/dev/null)" ]; then
    [ -z "$DOWN_SINCE" ] && DOWN_SINCE="$(date +%s)"
    if [ $(( $(date +%s) - DOWN_SINCE )) -ge "$DOWN_FOR" ]; then break; fi
  else
    DOWN_SINCE=""
  fi
  sleep 0.3
done

say "  waiting for failover to promote ${NEW_PRIMARY_SHORT}"
PROMOTED=0
for _ in $(seq 1 40); do
  CURRENT_PRIMARY="$(primary_of "$SHARD")"
  if [ -n "$CURRENT_PRIMARY" ] && \
     [ "$(printf '%s' "$CURRENT_PRIMARY" | grep -c "$NEW_PRIMARY_SHORT")" = "1" ]; then
    PROMOTED=1; break
  fi
  sleep 2
done
check_eq "$PROMOTED" "1" "the failover controller promoted ${NEW_PRIMARY_SHORT}"

SETTLED=0
for _ in $(seq 1 30); do
  if [ -n "$(balance_cents "$ACCOUNT")" ]; then SETTLED=1; break; fi
  sleep 2
done
check_eq "$SETTLED" "1" "shard ${SHARD} serves reads again after the failover"
POST_FAILOVER="$(balance_cents "$ACCOUNT")"
check_eq "$POST_FAILOVER" "$EXPECTED" "no acknowledged transaction was lost (${ACCOUNT} = ${EXPECTED}c)"

NEW="$(api POST /deposit "{\"account\":\"${ACCOUNT}\",\"amount_cents\":250,\"request_id\":\"exp2-after-$(date +%s%N)\"}")"
check_eq "$(field "$NEW" status)" success "the promoted primary accepts a new write"
check_eq "$(field "$NEW" instance)" "$NEW_PRIMARY_SHORT" "the write was served by the promoted primary"
check_eq "$(balance_cents "$ACCOUNT")" "$((EXPECTED + 250))" "the post-failover deposit is reflected"

NEW_EPOCH="$(registry_topology | python3 -c "import json,sys;print(json.load(sys.stdin)['topology'].get('$SHARD',{}).get('epoch',''))" 2>/dev/null)"
if [ -n "${NEW_EPOCH:-}" ] && [ "${NEW_EPOCH:-0}" -gt "${EPOCH_BEFORE:-0}" ]; then
  check 1 "the topology epoch advanced, ${EPOCH_BEFORE} -> ${NEW_EPOCH} (stale routes fenced)"
else
  check 0 "the topology epoch did not advance (got ${NEW_EPOCH:-none})"
fi

TOTAL="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
say "  platform total after failover: ${TOTAL}c"

finish "Experiment 2 (primary database failure)"
