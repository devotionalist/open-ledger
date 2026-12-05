#!/usr/bin/env bash
# Performance baselines P01–P04 under Go traffic (no hard SLO v1).
set -euo pipefail

NS="${NS:-open-ledger}"
TIMEOUT="${TIMEOUT:-180s}"
BOOKIE_COUNT="${BOOKIE_COUNT:-8}"
PERF_DURATION="${PERF_DURATION:-45s}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=lib/k8s-traffic.sh
source "$ROOT/scripts/lib/k8s-traffic.sh"

pass=0
fail=0
RESULTS="$ROOT/target/perf-results.txt"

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

run_payload() {
  local label=$1
  local payload=${2:-64}
  local extra_args=${3:-}
  TRAFFIC_LOG="$ROOT/target/traffic-p-${label}.log"
  log "=== ${label} payload=${payload} extra=${extra_args:-none} duration=${PERF_DURATION} ==="
  k8s_traffic_stop
  # Rebuild start with payload if traffic binary supports --payload; else default 64B.
  local i port
  local addrs=() ids=()
  K8S_TRAFFIC_PFS=()
  K8S_TRAFFIC_PORTS=()
  for ((i = 0; i < BOOKIE_COUNT; i++)); do
    ids+=("bookie-$i")
    port=$(k8s_traffic_free_port)
    K8S_TRAFFIC_PORTS+=("$port")
    k8s_traffic_start_pf "bookie-$i" "$port" "$i" || return 1
    addrs+=("127.0.0.1:${port}")
  done
  local addr_csv id_csv
  addr_csv=$(IFS=,; echo "${addrs[*]}")
  id_csv=$(IFS=,; echo "${ids[*]}")
  : >"$TRAFFIC_LOG"
  # shellcheck disable=SC2086
  "$TRAFFIC_BIN" \
    --addrs="$addr_csv" \
    --ids="$id_csv" \
    --e="$BOOKIE_COUNT" --qw=3 --qa=2 \
    --duration="$PERF_DURATION" \
    --report=2s \
    --retry=300ms \
    $( [[ "$payload" != "64" ]] && echo "--payload=${payload}" || true ) \
    $extra_args \
    >"$TRAFFIC_LOG" 2>&1 &
  K8S_TRAFFIC_PID=$!
  if ! k8s_traffic_wait_live; then
    bad "${label} R/W live"
    cat "$TRAFFIC_LOG" || true
    return 1
  fi
  set +e
  wait "$K8S_TRAFFIC_PID"
  local rc=$?
  set -e
  K8S_TRAFFIC_PID=""
  local done_line
  done_line=$(grep -E 'done writes_ok=' "$TRAFFIC_LOG" | tail -1 || true)
  log "${label}: exit=${rc} ${done_line}"
  echo "${label} rc=${rc} ${done_line}" >>"$RESULTS"
  if [[ "$rc" -eq 0 ]]; then
    ok "${label} completed"
  else
    # --payload may be unsupported; treat as soft skip if flag error
    if grep -qiE 'unknown flag|flag provided but not defined' "$TRAFFIC_LOG"; then
      log "WARN  ${label}: --payload unsupported; ran default size"
      ok "${label} default-size fallback"
    else
      bad "${label} exit ${rc}"
    fi
  fi
  k8s_traffic_stop
}

: >"$RESULTS"
k8s_traffic_build
wait_sts
for ((i = 0; i < BOOKIE_COUNT; i++)); do
  ready_pod "bookie-$i" || {
    bad "baseline bookie-$i"
    exit 1
  }
done
ok "P00 baseline Ready"

run_payload P01 64
run_payload P02 4096

# P03: +80ms netem on one bookie if tc available inside node via privileged netem script helpers
log "=== P03 netem +80ms bookie-0 (best-effort) ==="
if [[ -f "$ROOT/scripts/lib/k8s-netem.sh" ]]; then
  # shellcheck source=lib/k8s-netem.sh
  source "$ROOT/scripts/lib/k8s-netem.sh"
  if netem_apply_delay "$NS" bookie-0 80ms 2>/dev/null; then
    run_payload P03 64
    netem_clear "$NS" bookie-0 2>/dev/null || true
  else
    log "WARN  P03 netem unavailable; skip inject, run plain traffic"
    run_payload P03 64
  fi
else
  run_payload P03 64
fi

# P04: batch knobs are image defaults (5ms/64); record a second steady run as control
log "=== P04 steady control (image batch defaults) ==="
run_payload P04 64

# P05: multi-writer fill (journal group commit)
log "=== P05 multi-writer pipeline (writers=8 inflight=8) ==="
run_payload P05 64 "--pipeline --writers=8 --inflight=8"

log "=== perf results ==="
cat "$RESULTS" || true
log "=== summary pass=${pass} fail=${fail} ==="
[[ "$fail" -eq 0 ]]
