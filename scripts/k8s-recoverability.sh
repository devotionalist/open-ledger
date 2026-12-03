#!/usr/bin/env bash
# Recoverability RC01–RC04 under continuous R/W; RC05/M3 deferred to k8s-ar-e2e.sh.
set -euo pipefail

NS="${NS:-open-ledger}"
TIMEOUT="${TIMEOUT:-300s}"
BOOKIE_COUNT="${BOOKIE_COUNT:-8}"
TRAFFIC_DURATION="${TRAFFIC_DURATION:-180s}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=lib/k8s-traffic.sh
source "$ROOT/scripts/lib/k8s-traffic.sh"

pass=0
fail=0
TRAFFIC_LOG="$ROOT/target/traffic-rc.log"

log() { printf '%s\n' "$*"; }
ok() { pass=$((pass + 1)); log "PASS  $*"; }
bad() { fail=$((fail + 1)); log "FAIL  $*"; }

cleanup() { k8s_traffic_stop; }
trap cleanup EXIT

ready_pod() {
  kubectl -n "$NS" exec "$1" -c openledgerd -- /usr/local/bin/openledgerd --data-dir=/data --ready
}

wait_sts() {
  kubectl -n "$NS" rollout status statefulset/bookie --timeout="$TIMEOUT"
}

k8s_traffic_build
wait_sts
for ((i = 0; i < BOOKIE_COUNT; i++)); do
  kubectl -n "$NS" wait --for=condition=Ready "pod/bookie-$i" --timeout="$TIMEOUT"
done
ok "RC00 baseline Ready"

k8s_traffic_start "$TRAFFIC_DURATION"
k8s_traffic_wait_live || {
  bad "RC00 R/W live"
  exit 1
}
ok "RC00 R/W live"

# RC01 kill mid-traffic → continue same ledger (traffic client keeps ledger open)
log "=== RC01 kill mid-traffic bookie-0 ==="
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod bookie-0 --wait=true
wait_sts
ready_pod bookie-0
k8s_traffic_rebind 0 || true
if k8s_traffic_assert_advanced "$w0" "$r0" "RC01"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

# RC02 kill → other ledger traffic continues (same traffic process)
log "=== RC02 kill bookie-1 under multi-ledger traffic ==="
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod bookie-1 --wait=true
wait_sts
ready_pod bookie-1
k8s_traffic_rebind 1 || true
if k8s_traffic_assert_advanced "$w0" "$r0" "RC02"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

# RC03 after soft partition heal → read-verify via traffic reads_ok
log "=== RC03 isolate then heal bookie-4 (iptables DROP if available) ==="
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
if kubectl -n "$NS" exec bookie-4 -c openledgerd -- sh -c 'command -v iptables >/dev/null' 2>/dev/null; then
  kubectl -n "$NS" exec bookie-4 -c openledgerd -- sh -c \
    'iptables -A INPUT -p tcp --dport 3181 -j DROP; iptables -A OUTPUT -p tcp --sport 3181 -j DROP' \
    || true
  sleep 5
  kubectl -n "$NS" exec bookie-4 -c openledgerd -- sh -c \
    'iptables -D INPUT -p tcp --dport 3181 -j DROP; iptables -D OUTPUT -p tcp --sport 3181 -j DROP' \
    || true
  sleep 5
  if k8s_traffic_assert_advanced "$w0" "$r0" "RC03"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi
else
  # Fallback: delete/recreate approximates brief outage + heal
  kubectl -n "$NS" delete pod bookie-4 --wait=true
  wait_sts
  ready_pod bookie-4
  k8s_traffic_rebind 4 || true
  if k8s_traffic_assert_advanced "$w0" "$r0" "RC03-fallback"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi
fi

# RC04 short-grace crash-like kill
log "=== RC04 crash-like kill bookie-5 (grace=0) ==="
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod bookie-5 --grace-period=0 --force --wait=false
sleep 2
kubectl -n "$NS" wait --for=condition=Ready pod/bookie-5 --timeout="$TIMEOUT"
ready_pod bookie-5
k8s_traffic_rebind 5 || true
if k8s_traffic_assert_advanced "$w0" "$r0" "RC04"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

log "=== RC05/M3 skipped here — use ./scripts/k8s-ar-e2e.sh ==="
ok "RC05 deferred to AR e2e"

log "=== summary pass=${pass} fail=${fail} ==="
[[ "$fail" -eq 0 ]]
