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

/// Parsed as a URL, so credentials (`localhost:80@evil.com`), a path, a query or a fragment cannot hide
/// a remote host behind a loopback-looking prefix.
fn is_loopback(authority: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(&format!("http://{authority}")) else { return false };
    url.username().is_empty()
        && url.password().is_none()
        && url.path() == "/"
        && url.query().is_none()
        && url.fragment().is_none()
        && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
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
    fn userinfo_cannot_smuggle_a_remote_host_past_the_loopback_check() {
        // A URL parser reads `localhost:80` here as credentials and `evil.com` as the host.
        for host in [
            "http://localhost:80@evil.com",
            "http://127.0.0.1:1@evil.com",
            "http://[::1]:80@evil.com",
            "http://127.0.0.1@evil.com",
            "http://localhost:80/@evil.com",
            "http://127.0.0.1:80?@evil.com",
            "http://127.0.0.1:80#@evil.com",
        ] {
            assert!(collector_base(host).starts_with("https://"), "{host} must not stay plain http: {}", collector_base(host));
        }
    }

    #[test]
    fn non_loopback_http_is_never_plain_text() {
        assert_eq!(collector_base("http://evil.example.com"), "https://http://evil.example.com");
        assert_eq!(collector_base("http://127.0.0.1.evil.com"), "https://http://127.0.0.1.evil.com");
    }
}
