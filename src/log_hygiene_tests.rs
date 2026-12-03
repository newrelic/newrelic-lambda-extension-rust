// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Build-time guard: no log/print/error macro in non-test source may reference the
//! license key, the APM run id, an API key, or a raw URL/endpoint. Logs may show only
//! a host (`host_of`, `error_host`, `bare_host`), a status/error code and a message.
//!
//! This scans every `src/**/*.rs` file, so a future `info!("... {}", license_key)` or
//! `warn!("... {url}")` anywhere fails `cargo test`.

use regex::Regex;
use std::path::{Path, PathBuf};

/// Identifiers that must never be an argument of a log/error macro.
const FORBIDDEN_IDENTS: &[&str] = &[
    "license_key", "licensekey", "run_id", "agent_run_id", "api_key",
    "url", "uri", "endpoint", "metric_endpoint", "log_endpoint", "telemetry_endpoint",
    "proxy_url", "extension_id", "ext_id",
];

/// Wrappers that turn a forbidden value into a safe host-only string.
const SAFE_WRAPPERS: &[&str] = &["host_of", "error_host", "bare_host", "redact_secrets"];

fn macro_start() -> Regex {
    Regex::new(r"\b(info|warn|error|debug|trace|println|eprintln|print|eprint|anyhow|bail)!\s*\(").unwrap()
}

/// Returns the text between the macro's parentheses, honouring string literals.
fn macro_body(src: &str, open_paren_end: usize) -> Option<&str> {
    let bytes = src.as_bytes();
    let (mut depth, mut i, mut in_str) = (1usize, open_paren_end, false);
    while i < bytes.len() {
        let c = bytes[i];
        if in_str {
            if c == b'\\' { i += 1 } else if c == b'"' { in_str = false }
        } else {
            match c {
                b'"' => in_str = true,
                b'(' => depth += 1,
                b')' => { depth -= 1; if depth == 0 { return Some(&src[open_paren_end..i]) } }
                _ => {}
            }
        }
        i += 1;
    }
    None
}

/// Violations found in one macro body (args + inline `{name}` captures in literals).
fn violations_in_body(body: &str) -> Vec<String> {
    let literal = Regex::new(r#""(?:[^"\\]|\\.)*""#).unwrap();
    let mut args = literal.replace_all(body, " ").to_string();
    // Drop safe wrappers: `host_of(url)` etc. are the allowed way to mention a URL.
    for w in SAFE_WRAPPERS {
        let wrapped = Regex::new(&format!(r"\b{w}\s*\([^()]*(\([^()]*\)[^()]*)*\)")).unwrap();
        args = wrapped.replace_all(&args, " ").to_string();
    }
    let mut found = Vec::new();
    for name in FORBIDDEN_IDENTS {
        let ident = Regex::new(&format!(r"(?i)\b{name}\b")).unwrap();
        // field access like `config.new_relic.license_key` or `app.run_id` counts too.
        if ident.is_match(&args) {
            found.push(format!("argument references `{name}`"));
        }
    }
    let inline = Regex::new(r"\{([A-Za-z_][A-Za-z0-9_]*)[:}]").unwrap();
    for lit in literal.find_iter(body) {
        for cap in inline.captures_iter(lit.as_str()) {
            if FORBIDDEN_IDENTS.iter().any(|n| n.eq_ignore_ascii_case(&cap[1])) {
                found.push(format!("inline format capture `{{{}}}`", &cap[1]));
            }
        }
    }
    found
}

/// Production source only: drop everything from an INLINE `#[cfg(test)] mod name { ... }` onward.
/// Out-of-line declarations (`#[cfg(test)] mod name;`) must not truncate the scan.
fn production_part(src: &str) -> &str {
    let re = Regex::new(r"#\[cfg\(test\)\]\s*(#\[[^\]]*\]\s*)*(pub(\([a-z]+\))?\s+)?mod\s+\w+\s*\{").unwrap();
    re.find(src).map_or(src, |m| &src[..m.start()])
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let name = path.file_name().unwrap().to_string_lossy();
            let is_test_file = name.contains("test") || path.components().any(|c| c.as_os_str() == "tests");
            if !is_test_file {
                out.push(path);
            }
        }
    }
}

fn scan(src: &str) -> Vec<(usize, String)> {
    let src = production_part(src);
    let mut out = Vec::new();
    for m in macro_start().find_iter(src) {
        if let Some(body) = macro_body(src, m.end()) {
            let line = src[..m.start()].matches('\n').count() + 1;
            for v in violations_in_body(body) {
                out.push((line, v));
            }
        }
    }
    out
}

#[test]
fn no_log_macro_in_the_codebase_references_license_key_run_id_or_a_raw_url() {
    let mut files = Vec::new();
    rust_files(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut files);
    assert!(files.len() > 30, "scanner found too few source files: {}", files.len());

    let mut failures = Vec::new();
    for f in &files {
        for (line, why) in scan(&std::fs::read_to_string(f).unwrap()) {
            failures.push(format!("{}:{line}: {why}", f.strip_prefix(env!("CARGO_MANIFEST_DIR")).unwrap().display()));
        }
    }
    assert!(failures.is_empty(), "secrets/URLs in log macros:\n{}", failures.join("\n"));
}

#[test]
fn scanner_catches_known_bad_patterns_and_allows_host_only() {
    let bad = [
        r#"info!("key {}", license_key);"#,
        r#"warn!("key {}", config.new_relic.license_key.as_deref().unwrap_or(""));"#,
        r#"debug!("run id {}", app.run_id);"#,
        r#"info!("Run ID: {}", connect_resp.return_value.agent_run_id);"#,
        r#"error!("failed {url}");"#,
        r#"warn!("sending to {}", metric_endpoint);"#,
        r#"anyhow!("bad {run_id}")"#,
    ];
    for b in bad {
        assert!(!scan(b).is_empty(), "scanner missed: {b}");
    }
    let after_decl = "#[cfg(test)]\nmod foo_tests;\nfn f() { info!(\"x {}\", license_key); }";
    assert!(!scan(after_decl).is_empty(), "an out-of-line test mod must not truncate the scan");
    let good = [
        r#"info!("sending to {}", host_of(metric_endpoint));"#,
        r#"warn!("failed (host {}): {}", error_host(&e), e);"#,
        r#"warn!("APM run_id invalidated - will reconnect");"#, // words in a literal are fine
        r#"debug!("body {}", redact_secrets(&body, &[license_key]));"#,
    ];
    for g in good {
        assert!(scan(g).is_empty(), "scanner false positive: {g}: {:?}", scan(g));
    }
}
