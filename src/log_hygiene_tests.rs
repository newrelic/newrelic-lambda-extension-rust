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
    "license_key",
    "licensekey",
    "run_id",
    "agent_run_id",
    "api_key",
    "url",
    "uri",
    "endpoint",
    "metric_endpoint",
    "log_endpoint",
    "telemetry_endpoint",
    "proxy_url",
    "extension_id",
    "ext_id",
];

/// Wrappers that turn a forbidden value into a safe host-only string.
const SAFE_WRAPPERS: &[&str] = &["host_of", "error_host", "bare_host", "error_chain"];

fn macro_start() -> Regex {
    Regex::new(r"\b(info|warn|error|debug|trace|println|eprintln|print|eprint|anyhow|bail|panic|event|log)!\s*\(").unwrap()
}

/// Returns the text between the macro's parentheses, honouring string, raw-string and char literals.
fn macro_body(src: &str, open_paren_end: usize) -> Option<&str> {
    let bytes = src.as_bytes();
    let (mut depth, mut i) = (1usize, open_paren_end);
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    if bytes[i] == b'\\' {
                        i += 1
                    }
                    i += 1;
                }
            }
            b'r' if matches!(bytes.get(i + 1), Some(b'"' | b'#'))
                && !bytes
                    .get(i.wrapping_sub(1))
                    .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') =>
            {
                let hashes = bytes[i + 1..].iter().take_while(|c| **c == b'#').count();
                if bytes.get(i + 1 + hashes) == Some(&b'"') {
                    let end = format!("\"{}", "#".repeat(hashes));
                    i = src[i + 2 + hashes..]
                        .find(&end)
                        .map(|p| i + 2 + hashes + p + end.len() - 1)?;
                }
            }
            b'\''
                if bytes.get(i + 2) == Some(&b'\'')
                    || (bytes.get(i + 1) == Some(&b'\\') && bytes.get(i + 3) == Some(&b'\'')) =>
            {
                i += if bytes[i + 1] == b'\\' { 3 } else { 2 };
            }
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Some(&src[open_paren_end..i]);
                }
            }
            _ => {}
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
    // `redact_secrets` is safe only when given a non-empty secrets list: `redact_secrets(key, &[])` masks nothing.
    let redacted = Regex::new(r"\bredact_secrets\s*\([^()]*&\[\s*[^\]\s][^\]]*\]\s*\)").unwrap();
    args = redacted.replace_all(&args, " ").to_string();
    // `url = %host_of(u)`: the field NAME is not a value.
    args = Regex::new(r"\b[A-Za-z_][A-Za-z0-9_.]*\s*=\s*[%?]?")
        .unwrap()
        .replace_all(&args, " ")
        .to_string();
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
            if FORBIDDEN_IDENTS
                .iter()
                .any(|n| n.eq_ignore_ascii_case(&cap[1]))
            {
                found.push(format!("inline format capture `{{{}}}`", &cap[1]));
            }
        }
    }
    found
}

/// Production source only: remove every INLINE `#[cfg(test)] mod name { ... }` body (brace-balanced), so code
/// after a test module is still scanned. Out-of-line declarations (`#[cfg(test)] mod name;`) are kept.
pub(crate) fn production_part(src: &str) -> String {
    let re = Regex::new(r"#\[cfg\(test\)\]\s*(#\[[^\]]*\]\s*)*(pub(\([a-z]+\))?\s+)?(mod\s+\w+|(async\s+)?fn\s+\w+[^{;]*)\s*\{").unwrap();
    let mut out = String::new();
    let mut rest = src;
    while let Some(m) = re.find(rest) {
        out.push_str(&rest[..m.start()]);
        let mut depth = 1usize;
        let mut end = rest.len();
        for (i, c) in rest[m.end()..].char_indices() {
            match c {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = m.end() + i + 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

pub(crate) fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            let name = path.file_name().unwrap().to_string_lossy();
            let is_test_file = name.ends_with("_test.rs")
                || name.ends_with("_tests.rs")
                || name.starts_with("test_")
                || path.components().any(|c| c.as_os_str() == "tests");
            if !is_test_file {
                out.push(path);
            }
        }
    }
}

fn scan(src: &str) -> Vec<(usize, String)> {
    let src = production_part(src);
    let mut out = Vec::new();
    for m in macro_start().find_iter(&src) {
        let line = src[..m.start()].matches('\n').count() + 1;
        match macro_body(&src, m.end()) {
            Some(body) => out.extend(violations_in_body(body).into_iter().map(|v| (line, v))),
            None => out.push((
                line,
                "macro could not be parsed (unbalanced quote or paren) - not scanned".to_string(),
            )),
        }
    }
    out
}

#[test]
fn no_log_macro_in_the_codebase_references_license_key_run_id_or_a_raw_url() {
    let mut files = Vec::new();
    rust_files(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    assert!(
        files.len() > 30,
        "scanner found too few source files: {}",
        files.len()
    );

    let mut failures = Vec::new();
    for f in &files {
        for (line, why) in scan(&std::fs::read_to_string(f).unwrap()) {
            failures.push(format!(
                "{}:{line}: {why}",
                f.strip_prefix(env!("CARGO_MANIFEST_DIR"))
                    .unwrap()
                    .display()
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "secrets/URLs in log macros:\n{}",
        failures.join("\n")
    );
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
        r#"warn!("{}", redact_secrets(license_key, &[]));"#, // masks nothing
        r#"panic!("bad {}", license_key);"#,
        r#"tracing::event!(Level::INFO, "x {}", url);"#,
        "#[cfg(test)]\nmod t { fn a() {} }\nfn f() { info!(\"x {}\", license_key); }", // code AFTER an inline test mod
        "fn f() { info!(\"quote '\\\"' {}\", license_key); }", // char literal holding a quote
    ];
    for b in bad {
        assert!(!scan(b).is_empty(), "scanner missed: {b}");
    }
    let after_decl = "#[cfg(test)]\nmod foo_tests;\nfn f() { info!(\"x {}\", license_key); }";
    assert!(
        !scan(after_decl).is_empty(),
        "an out-of-line test mod must not truncate the scan"
    );
    let good = [
        r#"info!("sending to {}", host_of(metric_endpoint));"#,
        r#"warn!("failed (host {}): {}", error_host(&e), e);"#,
        r#"warn!("APM run_id invalidated - will reconnect");"#, // words in a literal are fine
        r#"debug!("body {}", redact_secrets(&body, &[license_key]));"#,
        r#"warn!(url = %host_of(u), "failed");"#, // field NAME is not a value
        r#"warn!("failed: {}", error_chain(&e));"#,
        "#[cfg(test)]\nmod t { fn a() { info!(\"{}\", license_key); } }\nfn f() {}", // inside a test mod is fine
    ];
    for g in good {
        assert!(
            scan(g).is_empty(),
            "scanner false positive: {g}: {:?}",
            scan(g)
        );
    }
}

#[test]
fn an_unparseable_macro_is_reported_not_skipped() {
    assert!(!scan("fn f() { info!(\"unterminated {}\", license_key; }").is_empty());
}

/// reqwest logs through the `log` crate, and at trace level prints proxy details that can carry credentials.
/// Those lines stay out of our logs only because `log` is NOT bridged into `tracing`. Do not add a bridge.
#[test]
fn the_log_crate_is_not_bridged_into_tracing() {
    let mut files = Vec::new();
    rust_files(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    for f in files {
        let src = std::fs::read_to_string(&f).unwrap();
        let src = production_part(&src);
        assert!(
            !src.contains("LogTracer") && !src.contains("tracing_log"),
            "{} bridges `log` into tracing (see this test)",
            f.display()
        );
    }
}
