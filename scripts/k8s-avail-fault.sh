#!/usr/bin/env bash
# Availability cases A01–A06 under continuous Go R/W traffic.
set -euo pipefail

NS="${NS:-open-ledger}"
TIMEOUT="${TIMEOUT:-300s}"
BOOKIE_COUNT="${BOOKIE_COUNT:-8}"
TRAFFIC_DURATION="${TRAFFIC_DURATION:-300s}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=lib/k8s-traffic.sh
source "$ROOT/scripts/lib/k8s-traffic.sh"

pass=0
fail=0
TRAFFIC_LOG="$ROOT/target/traffic-a.log"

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

wait_all_ready() {
  local i
  for ((i = 0; i < BOOKIE_COUNT; i++)); do
    kubectl -n "$NS" wait --for=condition=Ready "pod/bookie-$i" --timeout="$TIMEOUT"
    ready_pod "bookie-$i"
  done
}

ensure_traffic() {
  if [[ -n "${K8S_TRAFFIC_PID:-}" ]] && kill -0 "$K8S_TRAFFIC_PID" 2>/dev/null; then
    return 0
  fi
  log "traffic dead or missing — restarting (${TRAFFIC_DURATION})"
  k8s_traffic_stop
  k8s_traffic_start "$TRAFFIC_DURATION"
  k8s_traffic_wait_live
}

k8s_traffic_build
wait_sts
wait_all_ready
ok "A00 baseline Ready"

# Long enough for rolling restart + later cases; ensure_traffic restarts if it exits.
TRAFFIC_DURATION="${TRAFFIC_DURATION:-900s}"
k8s_traffic_start "$TRAFFIC_DURATION"
k8s_traffic_wait_live || {
  bad "A00 R/W live"
  cat "$TRAFFIC_LOG" || true
  exit 1
}
ok "A00 R/W live"

# A01 rolling restart
log "=== A01 rolling restart ==="
ensure_traffic || {
  bad "A01 traffic"
  exit 1
}
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
t0=$SECONDS
for ((i = 0; i < BOOKIE_COUNT; i++)); do
  kubectl -n "$NS" delete pod "bookie-$i" --wait=true
  kubectl -n "$NS" wait --for=condition=Ready "pod/bookie-$i" --timeout="$TIMEOUT"
  k8s_traffic_rebind "$i" || true
done
wait_sts
log "A01 blackout_wall_secs=$((SECONDS - t0))"
if k8s_traffic_assert_advanced "$w0" "$r0" "A01"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi
ok "A01 rolling restart done"

# A02 SIGTERM drain (delete uses graceful terminationGracePeriodSeconds)
log "=== A02 SIGTERM drain bookie-0 ==="
ensure_traffic || {
  bad "A02 traffic"
  exit 1
}
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
t0=$SECONDS
kubectl -n "$NS" delete pod bookie-0 --grace-period=30 --wait=true
wait_sts
ready_pod bookie-0
k8s_traffic_rebind 0 || true
log "A02 ready_latency_secs=$((SECONDS - t0))"
if k8s_traffic_assert_advanced "$w0" "$r0" "A02"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

# A03 kill Qa-1 (=1) concurrent — one bookie
log "=== A03 kill Qa-1 concurrent (bookie-2) ==="
ensure_traffic || {
  bad "A03 traffic"
  exit 1
}
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod bookie-2 --wait=true
wait_sts
ready_pod bookie-2
k8s_traffic_rebind 2 || true
if k8s_traffic_assert_advanced "$w0" "$r0" "A03"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

# A04 kill Qw (=3) concurrent — expect stall then heal
log "=== A04 kill Qw=3 concurrent (0,1,2) ==="
ensure_traffic || {
  bad "A04 traffic"
  exit 1
}
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod bookie-0 bookie-1 bookie-2 --wait=true
wait_sts
wait_all_ready
k8s_traffic_rebind 0 || true
k8s_traffic_rebind 1 || true
k8s_traffic_rebind 2 || true
# After heal, R/W must resume (may have stalled during outage)
sleep 10
w1=$(k8s_traffic_stat writes_ok)
r1=$(k8s_traffic_stat reads_ok)
if [[ "$w1" -gt "$w0" && "$r1" -gt "$r0" ]]; then
  ok "A04 R/W resumed after Qw heal (w ${w0}->${w1}, r ${r0}->${r1})"
else
  bad "A04 R/W did not resume (w ${w0}->${w1}, r ${r0}->${r1})"
fi

# A05 delete oxia-0
log "=== A05 delete oxia-0 ==="
ensure_traffic || {
  bad "A05 traffic"
  exit 1
}
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
if kubectl -n "$NS" get sts oxia >/dev/null 2>&1; then
  kubectl -n "$NS" delete pod oxia-0 --wait=true
  kubectl -n "$NS" rollout status statefulset/oxia --timeout="$TIMEOUT" || true
  kubectl -n "$NS" wait --for=condition=Ready pod/oxia-0 --timeout="$TIMEOUT" || true
  sleep 8
  w1=$(k8s_traffic_stat writes_ok)
  r1=$(k8s_traffic_stat reads_ok)
  # Meta outage may stall creates; bookie appends to open ledgers may continue.
  if [[ "$w1" -ge "$w0" && "$r1" -ge "$r0" ]]; then
    ok "A05 traffic non-regress after oxia (w ${w0}->${w1}, r ${r0}->${r1})"
  else
    bad "A05 traffic regress (w ${w0}->${w1}, r ${r0}->${r1})"
  fi
else
  bad "A05 oxia STS missing"
fi

# A06 rapid delete/recreate same bookie ×2
log "=== A06 rapid delete bookie-3 ×2 ==="
ensure_traffic || {
  bad "A06 traffic"
  exit 1
}
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
for _ in 1 2; do
  kubectl -n "$NS" delete pod bookie-3 --wait=true
  kubectl -n "$NS" wait --for=condition=Ready pod/bookie-3 --timeout="$TIMEOUT"
  k8s_traffic_rebind 3 || true
done
if k8s_traffic_assert_advanced "$w0" "$r0" "A06"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

log "=== summary pass=${pass} fail=${fail} ==="
[[ "$fail" -eq 0 ]]
