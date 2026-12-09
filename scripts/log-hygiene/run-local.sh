#!/usr/bin/env bash
# Local (no AWS) log-hygiene matrix. See README.md.
set -euo pipefail
cd "$(dirname "$0")/../.."
WORK="$(mktemp -d)"
export LOG_HYGIENE_PORT_BASE="${LOG_HYGIENE_PORT_BASE:-18460}"
export LOG_HYGIENE_OUT="${LOG_HYGIENE_OUT:-$WORK/log-hygiene-local.log}"
# In CI reuse the workspace target dir (cached); locally keep it out of the working tree.
if [ -n "${CI:-}" ]; then export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-target}"; else export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/tmp/wt-local-target}"; fi
MOCK_OUT="$WORK/mock.out"
python3 scripts/log-hygiene/mock_collector.py "$LOG_HYGIENE_PORT_BASE" >"$MOCK_OUT" 2>&1 &
MOCK_PID=$!
trap 'kill "$MOCK_PID" 2>/dev/null || true; rm -rf "$WORK"' EXIT
for _ in $(seq 1 50); do grep -q '^ready' "$MOCK_OUT" && break; sleep 0.2; done
grep -q '^ready' "$MOCK_OUT" || { echo "mock collector failed to start:"; cat "$MOCK_OUT"; exit 1; }
cat "$MOCK_OUT"
export LOG_HYGIENE_CA="$(awk '/^ready/{print $2}' "$MOCK_OUT")"
export SSL_CERT_FILE="$LOG_HYGIENE_CA"   # the classical-TLS fallback client reads roots from the platform store/env
rc=0
cargo test --locked local_log_matrix -- --ignored --nocapture 2>&1 | tee "$WORK/test.out" || rc=$?
# `cargo test <filter>` exits 0 when the filter matches nothing; require that the matrix really ran.
grep -q "1 passed" "$WORK/test.out" || { echo "log-hygiene matrix did not run (0 tests matched?) - failing"; exit 1; }
echo "full captured log: $LOG_HYGIENE_OUT"
exit $rc
