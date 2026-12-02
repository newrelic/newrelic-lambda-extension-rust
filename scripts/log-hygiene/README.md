# Local log-hygiene matrix

    scripts/log-hygiene/run-local.sh

Needs `python3`, `openssl`, cargo, and the line `#[cfg(test)] mod log_hygiene_local_tests;` in `src/main.rs`.
Env: `LOG_HYGIENE_PORT_BASE` (18460), `LOG_HYGIENE_OUT` (/tmp/log-hygiene-local.log), `CARGO_TARGET_DIR` (/tmp/wt-local-target).

`mock_collector.py` serves HTTPS on 127.0.0.1, one port per mode (ok, nonjson, h500, h401, h429, reset,
redirect, hang, wrongshape, echo). The ignored test `local_log_matrix_prints_every_level_and_finds_no_secrets`
calls the real preconnect/connect/send_*/ApmApp::new against each, captures every log level (TRACE+),
prints a per-mode/per-level table, writes the full log, and fails if the sentinel license key, sentinel run id,
`license_key=`, `run_id=` or `https://` appear in any log line or returned error.

Proves: those code paths do not leak in-process, at any level, for these failure shapes.
Does not prove: anything about a real Lambda run (extension log forwarding, Lambda/Telemetry API, proxies,
real collector replies), or code paths not exercised here (config loading, other senders, the main event loop).
Certificate checks are disabled in the test client; the mock is local only and never public.
