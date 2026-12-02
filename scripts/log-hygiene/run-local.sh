#!/usr/bin/env bash
# Local (no AWS) log-hygiene matrix. See README.md.
set -euo pipefail
cd "$(dirname "$0")/../.."
export LOG_HYGIENE_PORT_BASE="${LOG_HYGIENE_PORT_BASE:-18460}"
export LOG_HYGIENE_OUT="${LOG_HYGIENE_OUT:-/tmp/log-hygiene-local.log}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/wt-local-target}"
MOCK_OUT="$(mktemp)"
python3 scripts/log-hygiene/mock_collector.py "$LOG_HYGIENE_PORT_BASE" >"$MOCK_OUT" 2>&1 &
MOCK_PID=$!
trap 'kill "$MOCK_PID" 2>/dev/null || true; rm -f "$MOCK_OUT"' EXIT
for _ in $(seq 1 50); do grep -q '^ready' "$MOCK_OUT" && break; sleep 0.2; done
grep -q '^ready' "$MOCK_OUT" || { echo "mock collector failed to start:"; cat "$MOCK_OUT"; exit 1; }
cat "$MOCK_OUT"
export LOG_HYGIENE_CA="$(awk '/^ready/{print $2}' "$MOCK_OUT")"
export SSL_CERT_FILE="$LOG_HYGIENE_CA"   # the classical-TLS fallback client reads roots from the platform store/env
rc=0
cargo test local_log_matrix -- --ignored --nocapture || rc=$?
echo "full captured log: $LOG_HYGIENE_OUT"
exit $rc
