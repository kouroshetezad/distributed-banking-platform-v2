#!/usr/bin/env bash
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
NAMESPACE="${NAMESPACE:-bank}"

if [ "${1:-}" = "--fresh" ]; then
  echo "deleting namespace ${NAMESPACE} and re-applying manifests"
  kubectl delete namespace "$NAMESPACE" --wait=true >/dev/null 2>&1

  if command -v minikube >/dev/null 2>&1; then
    kubectl get pv -o custom-columns=NAME:.metadata.name,PATH:.spec.hostPath.path \
        --no-headers 2>/dev/null \
      | awk -v ns="/$NAMESPACE/" '$2 ~ ns {print $1}' \
      | while read -r pv; do
          [ -n "$pv" ] && kubectl delete pv "$pv" --ignore-not-found >/dev/null 2>&1
        done
    minikube ssh -- sudo rm -rf "/tmp/hostpath-provisioner/$NAMESPACE" >/dev/null 2>&1 || true
  fi

  kubectl apply -f "$HERE/../base/" >/dev/null 2>&1
else
  echo "restarting workloads in ${NAMESPACE} (data and topology preserved)"
  kubectl rollout restart -n "$NAMESPACE" \
    statefulset/registry statefulset/shard-a-db statefulset/shard-b-db \
    statefulset/coordinator \
    deployment/gateway deployment/shard-a-app deployment/shard-b-app \
    deployment/failover deployment/selfhealer >/dev/null 2>&1
fi

echo "waiting for Pods to become Ready"
for d in $(kubectl get deploy -n "$NAMESPACE" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
  kubectl rollout status -n "$NAMESPACE" "deployment/$d" --timeout=120s >/dev/null 2>&1
done
for s in $(kubectl get statefulset -n "$NAMESPACE" -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
  kubectl rollout status -n "$NAMESPACE" "statefulset/$s" --timeout=120s >/dev/null 2>&1
done
kubectl get pods -n "$NAMESPACE"
