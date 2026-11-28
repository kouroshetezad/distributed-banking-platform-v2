#!/usr/bin/env bash
set -uo pipefail

NAMESPACE="${NAMESPACE:-bank}"
GATEWAY_PORT="${GATEWAY_PORT:-30800}"
GATEWAY="${GATEWAY:-http://$(minikube ip 2>/dev/null || echo 127.0.0.1):${GATEWAY_PORT}}"

PASS_COUNT=0
FAIL_COUNT=0

say()  { printf '%s\n' "$*"; }
step() { printf '\n=== %s ===\n' "$*"; }

api() {
  local method="$1" path="$2" body="${3:-}"
  if [ -n "$body" ]; then
    curl -s -m 20 -X "$method" "${GATEWAY}${path}" \
      -H 'Content-Type: application/json' -d "$body"
  else
    curl -s -m 20 -X "$method" "${GATEWAY}${path}"
  fi
}

field() {
  python3 -c "import json,sys; d=json.loads(sys.argv[1]); print(d.get(sys.argv[2],''))" "$1" "$2" 2>/dev/null
}

check() {
  local condition="$1" message="$2"
  if [ "$condition" = "1" ]; then
    printf '  PASS  %s\n' "$message"; PASS_COUNT=$((PASS_COUNT+1))
  else
    printf '  FAIL  %s\n' "$message"; FAIL_COUNT=$((FAIL_COUNT+1))
  fi
}

check_eq() {
  local actual="$1" expected="$2" message="$3"
  if [ "$actual" = "$expected" ]; then
    printf '  PASS  %s (%s)\n' "$message" "$actual"; PASS_COUNT=$((PASS_COUNT+1))
  else
    printf '  FAIL  %s: expected %s, got %s\n' "$message" "$expected" "$actual"
    FAIL_COUNT=$((FAIL_COUNT+1))
  fi
}

in_pod() {
  local pod="$1"; shift
  kubectl exec -n "$NAMESPACE" "$pod" -- python3 -c "$@"
}

member_status() {
  local pod="$1" path="${2:-/replicate/status}"
  kubectl exec -n "$NAMESPACE" "$pod" -- python3 -c \
    "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080${path}',timeout=6).read().decode())" 2>/dev/null
}

balance_json() { api GET "/account?account=$1"; }

balance_cents() { field "$(balance_json "$1")" balance_cents; }

registry_topology() {
  kubectl exec -n "$NAMESPACE" registry-0 -- python3 -c \
    "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8500/db-topology',timeout=6).read().decode())" 2>/dev/null
}

primary_of() {
  registry_topology | python3 -c \
    "import json,sys;print(json.load(sys.stdin)['topology'].get(sys.argv[1],{}).get('primary',''))" "$1" 2>/dev/null
}

finish() {
  local title="$1"
  printf '\n%s\n' '------------------------------------------------------------------------------'
  printf '%s: %d passed, %d failed\n' "$title" "$PASS_COUNT" "$FAIL_COUNT"
  printf '%s\n' '------------------------------------------------------------------------------'
  [ "$FAIL_COUNT" -eq 0 ]
}

require_gateway() {
  if ! curl -s -m 5 "${GATEWAY}/health" >/dev/null 2>&1; then
    say "gateway not reachable at ${GATEWAY}; is the bank namespace deployed?"
    exit 2
  fi
  local ok=0
  for _ in $(seq 1 40); do
    if [ -n "$(balance_cents A0001)" ]; then ok=1; break; fi
    sleep 2
  done
  if [ "$ok" != "1" ]; then
    say "platform did not become ready to serve reads within 80s"
    exit 2
  fi
}
