# Shared continuous R/W traffic helpers for Colima k8s fault scripts.
# shellcheck shell=bash

: "${NS:=open-ledger}"
: "${BOOKIE_COUNT:=8}"
: "${GO_CLIENT:=$HOME/workspace/open-ledger-client-go}"
: "${ROOT:=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
: "${TRAFFIC_BIN:=$ROOT/target/ol-traffic}"
: "${TRAFFIC_LOG:=$ROOT/target/traffic-shared.log}"

K8S_TRAFFIC_PFS=()
K8S_TRAFFIC_PORTS=()
K8S_TRAFFIC_PID=""

k8s_traffic_need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing command: $1" >&2
    return 2
  }
}

k8s_traffic_free_port() {
  python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
}

k8s_traffic_wait_tcp() {
  local addr=$1
  local deadline=$((SECONDS + 30))
  while (( SECONDS < deadline )); do
    if python3 - "$addr" <<'PY'
import socket, sys
host, port = sys.argv[1].rsplit(":", 1)
s = socket.socket()
s.settimeout(0.5)
try:
    s.connect((host, int(port)))
except Exception:
    sys.exit(1)
else:
    s.close()
PY
    then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

k8s_traffic_build() {
  k8s_traffic_need go
  k8s_traffic_need python3
  [[ -d "$GO_CLIENT" ]] || {
    echo "GO_CLIENT not found: $GO_CLIENT" >&2
    return 2
  }
  mkdir -p "$(dirname "$TRAFFIC_BIN")"
  (cd "$GO_CLIENT" && go build -o "$TRAFFIC_BIN" ./cmd/traffic)
}

k8s_traffic_start_pf() {
  local id=$1 port=$2 idx=$3
  if [[ -n "${K8S_TRAFFIC_PFS[$idx]:-}" ]] && kill -0 "${K8S_TRAFFIC_PFS[$idx]}" 2>/dev/null; then
    kill "${K8S_TRAFFIC_PFS[$idx]}" 2>/dev/null || true
    wait "${K8S_TRAFFIC_PFS[$idx]}" 2>/dev/null || true
  fi
  kubectl -n "$NS" port-forward "pod/$id" "${port}:3181" >/tmp/ol-pf-${id}.log 2>&1 &
  K8S_TRAFFIC_PFS[$idx]=$!
  k8s_traffic_wait_tcp "127.0.0.1:${port}"
}

k8s_traffic_stat() {
  local key=$1
  local v
  v=$(grep -E "${key}=" "$TRAFFIC_LOG" 2>/dev/null | tail -1 | sed -n "s/.*${key}=\\([0-9]*\\).*/\\1/p" || true)
  echo "${v:-0}"
}

k8s_traffic_start() {
  local duration="${1:-120s}"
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
  mkdir -p "$(dirname "$TRAFFIC_LOG")"
  : >"$TRAFFIC_LOG"
  "$TRAFFIC_BIN" \
    --addrs="$addr_csv" \
    --ids="$id_csv" \
    --e="$BOOKIE_COUNT" --qw=3 --qa=2 \
    --duration="$duration" \
    --report=2s \
    --retry=300ms \
    >"$TRAFFIC_LOG" 2>&1 &
  K8S_TRAFFIC_PID=$!
}

k8s_traffic_wait_live() {
  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    if [[ -n "$K8S_TRAFFIC_PID" ]] && ! kill -0 "$K8S_TRAFFIC_PID" 2>/dev/null; then
      return 1
    fi
    if (( $(k8s_traffic_stat writes_ok) > 0 && $(k8s_traffic_stat reads_ok) > 0 )); then
      return 0
    fi
    sleep 1
  done
  return 1
}

k8s_traffic_assert_advanced() {
  local w0=$1 r0=$2 label=$3
  local w1 r1
  sleep 8
  w1=$(k8s_traffic_stat writes_ok)
  r1=$(k8s_traffic_stat reads_ok)
  if [[ "$w1" -gt "$w0" && "$r1" -gt "$r0" ]]; then
    echo "PASS  R/W advanced ${label} (w ${w0}->${w1}, r ${r0}->${r1})"
    return 0
  fi
  echo "FAIL  R/W stalled ${label} (w ${w0}->${w1}, r ${r0}->${r1})"
  return 1
}

k8s_traffic_rebind() {
  local ordinal=$1
  k8s_traffic_start_pf "bookie-${ordinal}" "${K8S_TRAFFIC_PORTS[$ordinal]}" "$ordinal"
}

k8s_traffic_stop() {
  if [[ -n "${K8S_TRAFFIC_PID:-}" ]] && kill -0 "$K8S_TRAFFIC_PID" 2>/dev/null; then
    kill "$K8S_TRAFFIC_PID" 2>/dev/null || true
    wait "$K8S_TRAFFIC_PID" 2>/dev/null || true
  fi
  K8S_TRAFFIC_PID=""
  local pid
  for pid in "${K8S_TRAFFIC_PFS[@]:-}"; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  K8S_TRAFFIC_PFS=()
}
