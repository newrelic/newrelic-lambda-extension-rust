# Log hygiene: keeping secrets out of logs

Rule: no log line at any level, and no returned error text, may contain the license key, APM run id,
extension id, a full URL, URL credentials or a query string. Logs show host, status/error code and message only.

Three layers guard this:

1. **Build-time scanner** (`src/log_hygiene_tests.rs`, runs in plain `cargo test`, so in the `test` CI job).
   Scans every non-test `src/**/*.rs` log macro (`info!/warn!/error!/debug!/trace!/println!/eprintln!/anyhow!/bail!/panic!/event!/log!`)
   and fails on a forbidden identifier (`license_key`, `run_id`, `url`, `endpoint`, ...) unless it is wrapped in
   `host_of`, `error_host`, `bare_host`, `error_chain` or `redact_secrets(.., &[secrets])`.
   It also fails if the `log` crate is bridged into `tracing` (reqwest prints proxy details through `log`).
   **Limits (by design, name-based):** it cannot see inside a variable. `let m = format!("{url}"); warn!("{m}")`
   and `warn!("{e}")` with a raw `reqwest::Error` are not caught. Those are covered by review rules:
   always call `.without_url()` on a reqwest error before logging or returning it, and use `decode_json`
   instead of `response.json()` on key-bearing calls.
2. **Local failure-mode matrix** (this folder, `run-local.sh`, CI job `log-hygiene`).
3. **Real-Lambda scan** (not in CI; run by hand against a test stack).

## Local matrix

    scripts/log-hygiene/run-local.sh

Needs `python3`, `openssl`, cargo, and `#[cfg(test)] mod log_hygiene_local_tests;` in `src/main.rs`.
Env: `LOG_HYGIENE_PORT_BASE` (18460), `LOG_HYGIENE_OUT` (a temp file), `CARGO_TARGET_DIR`
(`target` in CI, `/tmp/wt-local-target` locally).

`mock_collector.py` serves HTTPS on 127.0.0.1, one port per mode (ok, nonjson, h500, h401, h429, reset,
redirect, hang, wrongshape, echo), using a throwaway CA that is deleted on exit. The ignored test
`local_log_matrix_prints_every_level_and_finds_no_secrets` trusts that CA (`LOG_HYGIENE_CA`, and `SSL_CERT_FILE`
for the classical-TLS fallback client), calls the real preconnect/connect/send_*/ApmApp::new against each mode,
captures every `tracing` level (TRACE and up), prints a per-mode/per-level table, writes the full log, and fails if
the sentinel license key, sentinel run id, `license_key=`, `run_id=` or `https://` appear in any log line or returned error.

The test also fails if the run was vacuous: no logs captured, `ok` mode not succeeding, or a failure mode
returning none of its expected status text. `run-local.sh` fails if `cargo test` matched 0 tests.

Proves: those code paths do not leak in-process, at any `tracing` level, for these failure shapes.
Does not prove: anything about a real Lambda run (log forwarding, Lambda/Telemetry API, proxies, real collector
replies), `log`-crate output (it is deliberately not bridged), or code paths not exercised here
(config loading, other senders, the main event loop).
The mock is local only and never public.
