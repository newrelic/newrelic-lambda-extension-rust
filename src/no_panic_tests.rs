// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Build-time guard: the extension must never panic (a panic stops telemetry for the whole
//! execution environment). Production code may not call `.unwrap()`, `.expect(..)`, `panic!`,
//! `unreachable!`, `todo!` or `unimplemented!`. Handle the error, or use a poison-tolerant
//! `lock_safe()` for mutexes.
//!
//! A call that can provably never fail (a regex literal, a constant) may stay if the line or the
//! line above carries a `// infallible: <why>` comment.
//!
//! Not covered: slice/array indexing, integer overflow and division by zero.

use crate::log_hygiene_tests::{production_part, rust_files};
use std::path::Path;

const PANICKING: &[&str] = &[
    ".unwrap()",
    ".expect(",
    "panic!(",
    "unreachable!(",
    "todo!(",
    "unimplemented!(",
];

fn offenders(src: &str) -> Vec<(usize, String)> {
    let prod = production_part(src);
    let lines: Vec<&str> = prod.lines().collect();
    let mut out = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let code = line.split("//").next().unwrap_or("");
        if !PANICKING.iter().any(|p| code.contains(p)) {
            continue;
        }
        let marked =
            line.contains("infallible:") || (i > 0 && lines[i - 1].contains("infallible:"));
        if !marked {
            out.push((i + 1, line.trim().to_string()));
        }
    }
    out
}

#[test]
fn production_code_has_no_unmarked_unwrap_expect_or_panic() {
    let mut files = Vec::new();
    rust_files(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
        &mut files,
    );
    let mut failures = Vec::new();
    for f in &files {
        for (line, text) in offenders(&std::fs::read_to_string(f).unwrap()) {
            failures.push(format!(
                "{}:{line}: {text}",
                f.strip_prefix(env!("CARGO_MANIFEST_DIR"))
                    .unwrap()
                    .display()
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "panicking calls in production code ({}):\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn the_guard_flags_panics_and_honours_the_infallible_marker() {
    assert_eq!(offenders("fn f() { x.unwrap(); }").len(), 1);
    assert_eq!(offenders("fn f() { x.expect(\"m\"); }").len(), 1);
    assert_eq!(offenders("fn f() { panic!(\"boom\"); }").len(), 1);
    assert!(offenders("fn f() { x.lock_safe(); y.unwrap_or(1); }").is_empty());
    assert!(
        offenders("// infallible: constant regex\nlet r = Regex::new(\"a\").unwrap();").is_empty()
    );
    assert!(offenders("let r = Regex::new(\"a\").unwrap(); // infallible: constant").is_empty());
    assert!(
        offenders("#[cfg(test)]\nmod t { fn a() { x.unwrap(); } }").is_empty(),
        "test modules are exempt"
    );
}
