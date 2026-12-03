#!/usr/bin/env bash
# Host smoke S01–S03 for openledgerd.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DIR="${SMOKE_DIR:-/tmp/ol-smoke-$$}"
pass=0
fail=0
ok() { pass=$((pass + 1)); echo "PASS  $*"; }
bad() { fail=$((fail + 1)); echo "FAIL  $*"; }

rm -rf "$DIR"
mkdir -p "$DIR"
echo "=== S01 smoke ==="
if cargo run -q -p openledgerd -- --data-dir "$DIR" --bookie-id bookie-0 --smoke; then
  [[ -f "$DIR/bookie_id" ]] && ok "S01 smoke+cookie" || bad "S01 cookie missing"
else
  bad "S01 smoke failed"
fi
echo "=== S02 ready ==="
if cargo run -q -p openledgerd -- --data-dir "$DIR" --bookie-id bookie-0 --ready; then
  ok "S02 ready"
else
  bad "S02 ready"
fi
echo "=== S03 cookie mismatch ==="
if cargo run -q -p openledgerd -- --data-dir "$DIR" --bookie-id bookie-1 >/dev/null 2>&1; then
  bad "S03 should refuse open"
else
  ok "S03 cookie mismatch refused"
fi
rm -rf "$DIR"
echo "=== summary pass=${pass} fail=${fail} ==="
[[ "$fail" -eq 0 ]]
