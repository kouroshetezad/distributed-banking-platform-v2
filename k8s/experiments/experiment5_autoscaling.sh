#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
source "$HERE/common.sh"
require_gateway

step "Experiment 5: autoscaling under load"

TOTAL_BEFORE="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
MIN_REPLICAS="$(kubectl get hpa -n "$NAMESPACE" shard-a-app -o jsonpath='{.spec.minReplicas}' 2>/dev/null)"
MAX_REPLICAS="$(kubectl get hpa -n "$NAMESPACE" shard-a-app -o jsonpath='{.spec.maxReplicas}' 2>/dev/null)"
say "  shard-a-app HPA minReplicas=${MIN_REPLICAS}, max=${MAX_REPLICAS}"

METRICS_OK=0
for _ in $(seq 1 20); do
  CURRENT="$(kubectl get hpa -n "$NAMESPACE" shard-a-app -o jsonpath='{.status.currentReplicas}' 2>/dev/null)"
  if [ -n "$CURRENT" ]; then METRICS_OK=1; break; fi
  sleep 3
done
check_eq "$METRICS_OK" "1" "the HPA is receiving metrics"

say "  generating load against shard A ..."
LOAD_POD=bank-loadgen
kubectl delete pod -n "$NAMESPACE" "$LOAD_POD" --ignore-not-found --grace-period=0 --force >/dev/null 2>&1
kubectl run -n "$NAMESPACE" "$LOAD_POD" --image=bank/platform:latest --restart=Never \
  --overrides='{"spec":{"containers":[{"name":"load","image":"bank/platform:latest","imagePullPolicy":"IfNotPresent","command":["python3","-c","import json,threading,time,urllib.request\nstop=time.time()+90\ndef worker(i):\n    n=0\n    while time.time()<stop:\n        a=\"A%04d\"%(i*37+n%500+1)\n        try:\n            raw=urllib.request.urlopen(\"http://shard-a-app:8080/account?account=\"+a,timeout=5).read()\n            json.loads(raw)\n        except Exception: pass\n        n+=1\n    print(\"worker\",i,\"requests\",n)\nts=[threading.Thread(target=worker,args=(i,)) for i in range(8)]\n[t.start() for t in ts]\n[t.join() for t in ts]"]}]}}' \
  >/dev/null 2>&1

LOAD_UP=0
for _ in $(seq 1 20); do
  PHASE="$(kubectl get pod -n "$NAMESPACE" "$LOAD_POD" -o jsonpath='{.status.phase}' 2>/dev/null)"
  if [ "$PHASE" = "Running" ]; then LOAD_UP=1; break; fi
  if [ "$PHASE" = "Failed" ] || [ "$PHASE" = "Succeeded" ]; then break; fi
  sleep 3
done
check_eq "$LOAD_UP" "1" "the load generator is running inside the cluster"

HOST_LOAD_END=$(( $(date +%s) + 80 ))
(
  while [ "$(date +%s)" -lt "$HOST_LOAD_END" ]; do
    for a in A0001 A0002 A0003 A0004 A0005 A0006 A0007 A0008; do
      api GET "/account?account=$a" >/dev/null 2>&1
    done
  done
) &
HOST_LOAD_PID=$!

say "  waiting for the HPA to scale up"
SCALED_UP=0
MAX_SEEN="$MIN_REPLICAS"
for _ in $(seq 1 30); do
  DESIRED="$(kubectl get hpa -n "$NAMESPACE" shard-a-app -o jsonpath='{.status.desiredReplicas}' 2>/dev/null)"
  READY="$(kubectl get deploy -n "$NAMESPACE" shard-a-app -o jsonpath='{.status.readyReplicas}' 2>/dev/null)"
  [ -n "$DESIRED" ] && [ "$DESIRED" -gt "${MAX_SEEN:-0}" ] && MAX_SEEN="$DESIRED"
  if [ -n "$DESIRED" ] && [ "$DESIRED" -gt "$MIN_REPLICAS" ]; then SCALED_UP=1; break; fi
  sleep 3
done
wait "$HOST_LOAD_PID" 2>/dev/null
kubectl delete pod -n "$NAMESPACE" "$LOAD_POD" --grace-period=0 --force >/dev/null 2>&1

check_eq "$SCALED_UP" "1" "the HPA scaled shard-a-app above ${MIN_REPLICAS} under load (max seen ${MAX_SEEN})"

MARKER_RID="exp5-marker-$(date +%s%N)"
DEP="$(api POST /deposit "{\"account\":\"A0001\",\"amount_cents\":100,\"request_id\":\"$MARKER_RID\"}")"
check_eq "$(field "$DEP" status)" success "the platform still serves writes after the load"
check_eq "$(field "$DEP" action)" "deposit" "the write was a normal deposit"

TOTAL_AFTER="$(api GET '/audit/total' | python3 -c 'import json,sys;print(json.load(sys.stdin).get("total_cents",""))' 2>/dev/null)"
if [ -n "$TOTAL_BEFORE" ] && [ -n "$TOTAL_AFTER" ]; then
  check_eq "$TOTAL_AFTER" "$((TOTAL_BEFORE + 100))" "money is conserved across the autoscale run"
fi

say "  waiting for the HPA to scale back down"
SCALED_DOWN=0
for _ in $(seq 1 60); do
  DESIRED="$(kubectl get hpa -n "$NAMESPACE" shard-a-app -o jsonpath='{.status.desiredReplicas}' 2>/dev/null)"
  if [ -n "$DESIRED" ] && [ "$DESIRED" -le "$MIN_REPLICAS" ]; then SCALED_DOWN=1; break; fi
  sleep 6
done
check_eq "$SCALED_DOWN" "1" "the HPA scaled back down to ${MIN_REPLICAS} after the load stopped"

finish "Experiment 5 (autoscaling under load)"
