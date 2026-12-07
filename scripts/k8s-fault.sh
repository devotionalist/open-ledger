#!/usr/bin/env bash
# Process-level fault tests (F01–F05) under continuous Go R/W traffic.
set -euo pipefail

NS="${NS:-open-ledger}"
TIMEOUT="${TIMEOUT:-180s}"
BOOKIE_COUNT="${BOOKIE_COUNT:-3}"
TRAFFIC_DURATION="${TRAFFIC_DURATION:-180s}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# shellcheck source=lib/k8s-traffic.sh
source "$ROOT/scripts/lib/k8s-traffic.sh"

pass=0
fail=0

log() { printf '%s\n' "$*"; }
ok() { pass=$((pass + 1)); log "PASS  $*"; }
bad() { fail=$((fail + 1)); log "FAIL  $*"; }

cleanup() { k8s_traffic_stop; }
trap cleanup EXIT

need() {
  command -v "$1" >/dev/null 2>&1 || {
    log "missing command: $1"
    exit 2
  }
}

ready_pod() {
  local pod=$1
  kubectl -n "$NS" exec "$pod" -c openledgerd -- /usr/local/bin/openledgerd --data-dir=/data --ready
}

wait_sts() {
  kubectl -n "$NS" rollout status statefulset/bookie --timeout="$TIMEOUT"
}

cookie_on_node() {
  local ordinal=$1
  colima ssh -- sudo sh -c \
    "cat /var/lib/rancher/k3s/storage/pvc-*_open-ledger_data-bookie-${ordinal}/bookie_id 2>/dev/null" \
    | tr -d '\r' | head -n1
}

journal_on_node() {
  local ordinal=$1
  colima ssh -- sudo sh -c \
    "ls /var/lib/rancher/k3s/storage/pvc-*_open-ledger_data-bookie-${ordinal}/journal/journal-*.log >/dev/null 2>&1"
}

need kubectl
need colima
k8s_traffic_build

IDS=()
for ((i = 0; i < BOOKIE_COUNT; i++)); do
  IDS+=("bookie-$i")
done

log "=== F01 baseline (${BOOKIE_COUNT} bookies) ==="
wait_sts
all_ok=1
for id in "${IDS[@]}"; do
  if ! ready_pod "$id"; then
    all_ok=0
    break
  fi
done
if [[ "$all_ok" -eq 1 ]]; then
  ok "F01 ${BOOKIE_COUNT} pods ready"
else
  bad "F01 ready probe"
fi

TRAFFIC_LOG="$ROOT/target/traffic-f.log"
log "=== start R/W traffic duration=${TRAFFIC_DURATION} ==="
k8s_traffic_start "$TRAFFIC_DURATION"
if k8s_traffic_wait_live; then
  ok "F01 R/W live (w=$(k8s_traffic_stat writes_ok) r=$(k8s_traffic_stat reads_ok))"
else
  bad "F01 R/W did not start"
  cat "$TRAFFIC_LOG" || true
  exit 1
fi

log "=== F02 delete bookie-0 ==="
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod bookie-0 --wait=true
wait_sts
if ready_pod bookie-0; then
  ok "F02 bookie-0 ready after delete"
else
  bad "F02 bookie-0 not ready"
fi
cookie=$(cookie_on_node 0 || true)
if [[ "$cookie" == "bookie-0" ]] && journal_on_node 0; then
  ok "F02 cookie+journal on node for bookie-0"
else
  bad "F02 node data bookie-0 cookie='${cookie}'"
fi
k8s_traffic_rebind 0 || bad "F02 rebind pf bookie-0"
if k8s_traffic_assert_advanced "$w0" "$r0" "F02"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

last=$((BOOKIE_COUNT - 1))
log "=== F03 delete bookie-${last} ==="
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod "bookie-${last}" --wait=true
wait_sts
if ready_pod "bookie-${last}"; then
  ok "F03 bookie-${last} ready after delete"
else
  bad "F03 bookie-${last} not ready"
fi
cookie=$(cookie_on_node "$last" || true)
if [[ "$cookie" == "bookie-${last}" ]] && journal_on_node "$last"; then
  ok "F03 cookie+journal on node for bookie-${last}"
else
  bad "F03 node data bookie-${last} cookie='${cookie}'"
fi
k8s_traffic_rebind "$last" || bad "F03 rebind pf bookie-${last}"
if k8s_traffic_assert_advanced "$w0" "$r0" "F03"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

log "=== F04 delete bookie-0 and bookie-1 ==="
w0=$(k8s_traffic_stat writes_ok)
r0=$(k8s_traffic_stat reads_ok)
kubectl -n "$NS" delete pod bookie-0 bookie-1 --wait=true
wait_sts
all_ok=1
for id in "${IDS[@]}"; do
  if ! ready_pod "$id"; then
    all_ok=0
    break
  fi
done
if [[ "$all_ok" -eq 1 ]]; then
  ok "F04 all recovered"
else
  bad "F04 recovery"
fi
k8s_traffic_rebind 0 || bad "F04 rebind pf bookie-0"
k8s_traffic_rebind 1 || bad "F04 rebind pf bookie-1"
if k8s_traffic_assert_advanced "$w0" "$r0" "F04"; then pass=$((pass + 1)); else fail=$((fail + 1)); fi

log "=== F05 identity on PVC (sample 0,1,last) ==="
c0=$(cookie_on_node 0 || true)
c1=$(cookie_on_node 1 || true)
cl=$(cookie_on_node "$last" || true)
if [[ "$c0" == "bookie-0" && "$c1" == "bookie-1" && "$cl" == "bookie-${last}" ]]; then
  ok "F05 cookies match ordinals"
else
  bad "F05 cookies c0='${c0}' c1='${c1}' cl='${cl}'"
fi

log "=== summary pass=${pass} fail=${fail} ==="
[[ "$fail" -eq 0 ]]
