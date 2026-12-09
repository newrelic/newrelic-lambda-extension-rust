// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Base URL for APM collector calls. Always `https://{host}`, with one exception: a host written
//! as `http://` + a loopback address (`127.0.0.1`, `localhost`, `[::1]`), so a mock collector
//! on the same machine can be tested without TLS. The license key never leaves the machine in
//! that case; any other `http://` host is still sent as `https://http://...` and fails, as before.

/// `https://{host}`, or `http://{loopback}` when `host` is an explicit loopback http URL.
pub fn collector_base(host: &str) -> String {
    match host.strip_prefix("http://") {
        Some(rest) if is_loopback(rest) => format!("http://{}", rest.trim_end_matches('/')),
        _ => format!("https://{host}"),
    }
}

fn is_loopback(authority_and_path: &str) -> bool {
    let authority = authority_and_path.split('/').next().unwrap_or("");
    let name = match authority.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => authority.split(':').next().unwrap_or(""),
    };
    matches!(name, "127.0.0.1" | "localhost" | "::1")
}

#[cfg(test)]
mod tests {
    use super::collector_base;

    #[test]
    fn plain_host_is_https() {
        assert_eq!(collector_base("collector.newrelic.com"), "https://collector.newrelic.com");
    }

    #[test]
    fn loopback_http_is_kept_with_port() {
        assert_eq!(collector_base("http://127.0.0.1:9999"), "http://127.0.0.1:9999");
        assert_eq!(collector_base("http://localhost:80/"), "http://localhost:80");
        assert_eq!(collector_base("http://[::1]:8080"), "http://[::1]:8080");
    }

    #[test]
    fn non_loopback_http_is_never_plain_text() {
        assert_eq!(collector_base("http://evil.example.com"), "https://http://evil.example.com");
        assert_eq!(collector_base("http://127.0.0.1.evil.com"), "https://http://127.0.0.1.evil.com");
    }
}
