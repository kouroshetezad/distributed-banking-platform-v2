#!/usr/bin/env bash
set -euo pipefail

ROLE="${ROLE:-shard}"

case "$ROLE" in
  shard)
    db_role="${DB_ROLE:-primary}"
    primary_url="${PRIMARY_URL:-}"
    if [ -n "${K8S_POD_NAME:-}" ]; then
      ordinal="${K8S_POD_NAME##*-}"
      shard_lc="$(echo "${SHARD}" | tr '[:upper:]' '[:lower:]')"
      if [ "${ordinal}" = "0" ]; then
        db_role="primary"
      else
        db_role="standby"
        primary_url="${primary_url:-http://shard-${shard_lc}-db-0.shard-${shard_lc}-db:${SHARD_PORT:-8080}}"
      fi
    fi
    exec python -m platform.shard_server \
      --host 0.0.0.0 --port "${SHARD_PORT:-8080}" \
      --shard "${SHARD:?SHARD is required for a shard replica}" \
      --db "${SHARD_DB:-/data/shard-${SHARD}.db}" \
      --cluster "${CLUSTER:-compose}" \
      --role "${db_role}" \
      --primary-url "${primary_url}" \
      --registry-url "${REGISTRY_URL:-}" \
      ${SEED_BALANCE:+--seed-balance "$SEED_BALANCE"} \
      ${SEED_STEP:+--seed-step "$SEED_STEP"} \
      ${NO_SEED:+--no-seed}
    ;;
  gateway)
    exec python -m platform.gateway \
      --host 0.0.0.0 --port "${GATEWAY_PORT:-8000}" \
      --registry-db "${REGISTRY_DB_PATH:-/data/registry.db}" \
      --registry-url "${REGISTRY_URL:-}" \
      --replicas "${SHARD_REPLICAS:-}" \
      --coordinator "${COORDINATOR_URL:-}" \
      --strategy "${REPLICA_STRATEGY:-least_connections}"
    ;;
  coordinator)
    exec python -m platform.coordinator \
      --host 0.0.0.0 --port "${COORDINATOR_PORT:-8100}" \
      --gateway "${GATEWAY_URL:?GATEWAY_URL is required}" \
      --db "${COORDINATOR_DB_PATH:-/data/coordinator.db}"
    ;;
  shardmap)
    exec python -m platform.shardmap_service \
      --host 0.0.0.0 --port "${SHARDMAP_PORT:-8500}" \
      --db "${REGISTRY_DB_PATH:-/data/registry.db}" \
      --ranges "${SHARD_RANGES:-A:A0001-A1000,B:A1001-A2000}" \
      --replicas "${SHARD_REPLICAS:-}" \
      --gateway "${GATEWAY_URL:-}"
    ;;
  selfhealer)
    exec python -m platform.selfhealing \
      --registry-db "${REGISTRY_DB_PATH:-/data/registry.db}" \
      --desired "${DESIRED_REPLICAS:-2}" \
      --interval "${HEAL_INTERVAL:-2.0}"
    ;;
  frontend)
    exec python -m platform.frontend \
      --host 0.0.0.0 --port "${FRONTEND_PORT:-8080}" \
      --registry-db "${REGISTRY_DB_PATH:-/data/registry.db}" \
      --registry-url "${REGISTRY_URL:-}" \
      --shard "${SHARD:-}"
    ;;
  failover)
    exec python -m platform.failover \
      --host 0.0.0.0 --port "${FAILOVER_PORT:-8600}" \
      --registry-db "${REGISTRY_DB_PATH:-/data/registry.db}" \
      --registry-url "${REGISTRY_URL:-}" \
      --interval "${FAILOVER_INTERVAL:-2.0}" \
      --timeout "${FAILOVER_TIMEOUT:-2.0}"
    ;;
  k8s-selfhealer)
    exec python -m platform.k8s_selfhealing
    ;;
  bootstrap)
    exec python -m platform.bootstrap \
      --registry-url "${REGISTRY_URL:-http://registry:8500}" \
      --namespace "${NAMESPACE:-bank}" \
      --shards "${SHARDS:-A,B}" \
      --members "${DB_MEMBERS:-2}" \
      --app-replicas "${APP_REPLICAS:-A:http://shard-a-app:8080;B:http://shard-b-app:8080}"
    ;;
  *)
    echo "unknown ROLE=$ROLE (want shard|gateway|coordinator|shardmap|selfhealer)" >&2
    exit 2
    ;;
esac
