// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Local (no AWS) log-hygiene matrix. Run via scripts/log-hygiene/run-local.sh, which starts
//! mock_collector.py first. Drives the real APM handshake/send code against every mock failure
//! mode, captures ALL log levels, prints a per-mode/per-level table and asserts no secret leaks.

use crate::config::deployment::{DeploymentContext, TelemetryMode};
use crate::newrelic::tls_fallback::DualTlsClient;
use regex::Regex;
use serial_test::serial;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::sync::{Arc, Mutex};

const KEY: &str = "SENTINELKEY9f3a1cNRAL";
const RUN_ID: &str = "SENTINELRUNID-7f3c91";
// Same order as mock_collector.py MODES.
const MODES: &[&str] = &[
    "ok",
    "nonjson",
    "h500",
    "h401",
    "h429",
    "reset",
    "redirect",
    "hang",
    "wrongshape",
    "echo",
];

#[derive(Clone, Default)]
pub(crate) struct Buf(pub(crate) Arc<Mutex<Vec<u8>>>);
impl Write for Buf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Buf {
    type Writer = Buf;
    fn make_writer(&'a self) -> Buf {
        self.clone()
    }
}

fn reset_globals() {
    crate::apm::connection::reset_connect_stats();
    crate::apm::connection::reset_handshake_fatal_for_test();
    crate::newrelic::tls_fallback::reset_for_test();
}

/// Runs every real entry point once against `host`; returns the error strings it produced.
async fn drive(host: &str) -> Vec<String> {
    // Trust the mock's throwaway CA (path from run-local.sh) instead of disabling verification.
    let ca_path = std::env::var("LOG_HYGIENE_CA")
        .expect("LOG_HYGIENE_CA must point at the mock's ca.pem (run-local.sh sets it)");
    let ca = reqwest::Certificate::from_pem(&std::fs::read(&ca_path).expect("read CA"))
        .expect("parse CA");
    let client = DualTlsClient::build(|| {
        reqwest::Client::builder()
            .add_root_certificate(ca.clone())
            .timeout(std::time::Duration::from_secs(2))
    });
    let deployment = DeploymentContext::Normal {
        mode: TelemetryMode::Apm,
    };
    let mut errs: Vec<String> = Vec::new();
    let mut note = |what: &str, r: Result<(), String>| {
        if let Err(e) = r {
            errs.push(format!("{what}: {e}"));
        }
    };
    let arn = "arn:aws:lambda:us-east-1:123456789012:function:test";

    note(
        "preconnect",
        crate::apm::connection::preconnect(&client, KEY, host, 2)
            .await
            .map(|_| ())
            .map_err(|e| format!("{e:#}")),
    );
    note(
        "connect",
        crate::apm::connection::connect(
            &client,
            KEY,
            host,
            "test",
            arn,
            "123456789012",
            "us-east-1",
            "1",
            "python",
            "1.0",
            2,
            None,
            deployment,
        )
        .await
        .map(|_| ())
        .map_err(|e| format!("{e:#}")),
    );
    let ev = [serde_json::json!({"type": "TransactionError"})];
    note(
        "send_error_events",
        crate::apm::collector::send_error_events(&client, KEY, host, RUN_ID, &ev, "req-1")
            .await
            .map_err(|e| format!("{e:#}")),
    );
    let data = [serde_json::json!(null), serde_json::json!({})];
    note(
        "send_apm_telemetry",
        crate::apm::collector::send_apm_telemetry(
            &client,
            KEY,
            host,
            RUN_ID,
            "metric_data",
            &data,
            "req-1",
        )
        .await
        .map_err(|e| format!("{e:#}")),
    );
    let metrics = [serde_json::json!({"name": "m", "type": "gauge", "value": 1, "timestamp": 1})];
    note(
        "send_platform_metrics",
        crate::apm::collector::send_platform_metrics(
            &client,
            KEY,
            &format!("https://{host}/metric/v1"),
            &metrics,
        )
        .await
        .map_err(|e| format!("{e:?} | {e}")),
    );
    let app = crate::apm::app::ApmApp::new(
        KEY.into(),
        host.into(),
        format!("https://{host}/metric/v1"),
        client,
        "test".into(),
        "test".into(),
        "1".into(),
        Some("123456789012".into()),
        Some("us-east-1".into()),
        2,
        deployment,
    )
    .await;
    note("ApmApp::new", app.map(|_| ()).map_err(|e| format!("{e:#}")));
    errs
}

#[tokio::test]
#[serial]
#[ignore = "needs scripts/log-hygiene/mock_collector.py running; use run-local.sh"]
async fn local_log_matrix_prints_every_level_and_finds_no_secrets() {
    let base: u16 = std::env::var("LOG_HYGIENE_PORT_BASE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(18460);
    let out =
        std::env::var("LOG_HYGIENE_OUT").unwrap_or_else(|_| "/tmp/log-hygiene-local.log".into());
    // rustls' own error text links to its docs page; that is library help text, not our URL.
    let rustls_help = regex::Regex::new(r"https://docs\.rs/rustls/\S*").unwrap();
    let leak = Regex::new(r"license_key=|run_id=|https://").unwrap();
    let level = Regex::new(r"^\s*(TRACE|DEBUG|INFO|WARN|ERROR)\s").unwrap();
    let digits = Regex::new(r"\d+").unwrap();
    let (mut full, mut leaks) = (String::new(), Vec::<String>::new());

    for (i, mode) in MODES.iter().enumerate() {
        let host = format!("127.0.0.1:{}", base + i as u16);
        reset_globals();
        let buf = Buf::default();
        let sub = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .without_time()
            .finish();
        let guard = tracing::subscriber::set_default(sub);
        let errs = drive(&host).await;
        drop(guard);

        let log = String::from_utf8_lossy(&buf.0.lock().unwrap()).to_string();
        let mut table: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for line in log.lines() {
            let lvl = level
                .captures(line)
                .map(|c| c[1].to_string())
                .unwrap_or_else(|| "CONT".into());
            table
                .entry(lvl)
                .or_default()
                .insert(digits.replace_all(line.trim(), "N").to_string());
            let line_checked = rustls_help.replace_all(line, "");
            if line.contains(KEY) || line.contains(RUN_ID) || leak.is_match(&line_checked) {
                leaks.push(format!("[{mode}] log: {line}"));
            }
        }
        for e in &errs {
            let e_checked = rustls_help.replace_all(e, "");
            if e.contains(KEY) || e.contains(RUN_ID) || leak.is_match(&e_checked) {
                leaks.push(format!("[{mode}] error: {e}"));
            }
        }
        // The test must prove the code ran and reached the mock: a dead mock would "pass" with zero leaks.
        assert!(
            !log.is_empty(),
            "[{mode}] captured no logs - mock unreachable or tracing capture broken"
        );
        let joined = errs.join("\n");
        match *mode {
            "ok" => assert!(
                errs.is_empty(),
                "[ok] the mock's success path must work, got: {joined}"
            ),
            "nonjson" => assert!(
                joined.contains("decoding"),
                "[nonjson] expected a decode error, got: {joined}"
            ),
            "h500" | "echo" => assert!(
                joined.contains("500"),
                "[{mode}] expected HTTP 500 in errors, got: {joined}"
            ),
            "h401" => assert!(
                joined.contains("401"),
                "[h401] expected HTTP 401 in errors, got: {joined}"
            ),
            "h429" => assert!(
                joined.contains("429"),
                "[h429] expected HTTP 429 in errors, got: {joined}"
            ),
            _ => assert!(
                !errs.is_empty(),
                "[{mode}] expected at least one error, got none"
            ),
        }
        println!(
            "\n===== mode={mode} host={host} ({} log lines, {} errors) =====",
            log.lines().count(),
            errs.len()
        );
        for (lvl, msgs) in &table {
            for m in msgs {
                println!("{lvl:>5} | {m}");
            }
        }
        for e in &errs {
            println!("RETURNED ERR | {e}");
        }
        full.push_str(&format!("===== mode={mode} =====\n{log}\n"));
        for e in &errs {
            full.push_str(&format!("RETURNED ERR | {e}\n"));
        }
    }
    std::fs::write(&out, &full).expect("write LOG_HYGIENE_OUT");
    println!("\nfull log written to {out}");
    assert!(
        leaks.is_empty(),
        "secrets/URLs leaked:\n{}",
        leaks.join("\n")
    );
}
