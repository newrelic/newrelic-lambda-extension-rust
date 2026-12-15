// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Tests for `newrelic::client`

use super::*;
use serial_test::serial;

#[test]
fn test_get_extension_name_with_version() {
    let name = get_extension_name_with_version();
    assert!(name.starts_with("newrelic-lambda-extension:"));
    assert_eq!(name, format!("{EXTENSION_NAME}:{EXTENSION_VERSION}"));
}

#[test]
fn test_get_backoff_delay_schedule() {
    assert_eq!(get_backoff_delay(1), std::time::Duration::from_millis(200));
    assert_eq!(get_backoff_delay(2), std::time::Duration::from_millis(400));
    assert_eq!(get_backoff_delay(3), std::time::Duration::from_millis(900));
    // Anything beyond the explicit schedule falls back to the same ceiling as attempt 3.
    assert_eq!(get_backoff_delay(4), std::time::Duration::from_millis(900));
    assert_eq!(get_backoff_delay(0), std::time::Duration::from_millis(900));
}

#[test]
fn test_build_outbound_client_without_proxy() {
    // Must not panic - `.expect()` inside build_outbound_client would fail the test.
    let _client = build_outbound_client(None);
}

#[test]
fn test_build_outbound_client_with_valid_proxy() {
    let _client = build_outbound_client(Some("http://proxy.internal:8080"));
}

#[test]
fn test_build_outbound_client_with_invalid_proxy_falls_back_to_no_proxy() {
    // An invalid proxy URL must not panic; build_proxy() logs a warning and
    // build_outbound_client() proceeds without a proxy.
    let _client = build_outbound_client(Some("not a valid url"));
}

#[test]
fn test_build_proxy_valid_url() {
    let proxy = build_proxy("http://proxy:8080");
    assert!(proxy.is_some());
}

#[test]
fn test_build_proxy_empty_url() {
    // Empty string is the one case reqwest::Proxy::all() rejects
    let proxy = build_proxy("");
    assert!(proxy.is_none());
}

#[test]
fn test_send_error_display_network() {
    let inner = reqwest::Client::builder()
        .build().unwrap()
        .get("http://[::1]:1/bad")
        .header("bad\nheader", "value")
        .build()
        .unwrap_err();
    let err = SendError::Network(inner);
    let display = format!("{}", err);
    assert!(display.starts_with("network error:"), "got: {}", display);
}

#[test]
fn test_send_error_display_server_exhausted() {
    let err = SendError::ServerExhausted { status: 503 };
    assert_eq!(format!("{}", err), "server error 503 after max retries");
}

#[test]
fn test_send_error_display_client_rejected() {
    let err = SendError::ClientRejected { status: 413 };
    assert_eq!(format!("{}", err), "client error 413 (not retryable)");
}

#[test]
fn test_send_error_debug_impl() {
    let err = SendError::ServerExhausted { status: 500 };
    let debug = format!("{:?}", err);
    assert!(debug.contains("ServerExhausted"), "got: {}", debug);
    assert!(debug.contains("500"), "got: {}", debug);
}

// ========================================================================
// NEW_RELIC_DATA_COLLECTION_TIMEOUT / NEW_RELIC_HTTP_TIMEOUT
// ========================================================================

#[test]
fn test_get_growing_backoff_delay_schedule() {
    // 200ms for attempts 1-3, doubling every 3 attempts, capped at 3s.
    for attempt in 1..=3 {
        assert_eq!(get_growing_backoff_delay(attempt), std::time::Duration::from_millis(200));
    }
    for attempt in 4..=6 {
        assert_eq!(get_growing_backoff_delay(attempt), std::time::Duration::from_millis(400));
    }
    for attempt in 7..=9 {
        assert_eq!(get_growing_backoff_delay(attempt), std::time::Duration::from_millis(800));
    }
    for attempt in 10..=12 {
        assert_eq!(get_growing_backoff_delay(attempt), std::time::Duration::from_millis(1600));
    }
    // Stage caps at 4 (3000ms) from attempt 13 onward, including well past 20.
    for attempt in [13, 14, 15, 20, 100] {
        assert_eq!(get_growing_backoff_delay(attempt), std::time::Duration::from_millis(3000));
    }
}

#[test]
fn test_retry_allowed_none_budget_uses_fixed_count() {
    // Unset env var: unchanged fixed-retry-count behavior, budget/elapsed ignored.
    assert!(retry_allowed(0, std::time::Duration::from_secs(999), None, 3));
    assert!(retry_allowed(2, std::time::Duration::from_secs(999), None, 3));
    assert!(!retry_allowed(3, std::time::Duration::ZERO, None, 3));
}

#[test]
fn test_retry_allowed_some_budget_uses_elapsed_time() {
    let budget = Some(std::time::Duration::from_secs(10));
    // Under budget, few retries so far -> allowed regardless of max_retries.
    assert!(retry_allowed(5, std::time::Duration::from_secs(5), budget, 3));
    // Budget elapsed -> not allowed even with few retries.
    assert!(!retry_allowed(1, std::time::Duration::from_secs(10), budget, 3));
    assert!(!retry_allowed(1, std::time::Duration::from_secs(11), budget, 3));
}

#[test]
fn test_retry_allowed_some_budget_caps_at_20_attempts() {
    // 20-attempt safety net fires even when the time budget hasn't elapsed.
    let budget = Some(std::time::Duration::from_secs(999));
    assert!(retry_allowed(19, std::time::Duration::from_secs(1), budget, 3));
    assert!(!retry_allowed(20, std::time::Duration::from_secs(1), budget, 3));
    assert!(!retry_allowed(25, std::time::Duration::from_secs(1), budget, 3));
}

#[test]
fn test_summarize_response_body_extracts_title() {
    let body = "<html><head><title>503 Service Unavailable</title></head><body>...</body></html>";
    assert_eq!(summarize_response_body(body), "503 Service Unavailable");
}

#[test]
fn test_summarize_response_body_no_title_truncates() {
    let body = "a".repeat(500);
    let summary = summarize_response_body(&body);
    assert_eq!(summary.chars().count(), 200);
}

#[test]
fn test_summarize_response_body_short_plain_text_unchanged() {
    assert_eq!(summarize_response_body("  plain error  "), "plain error");
}

/// Covers the proxy-configured branch inside `NewRelicClient::new`'s
/// `DualTlsClient::build` closure — no prior test set `proxy_url`, so this
/// path (shared by both the primary and classical client builds) was never
/// exercised.
#[test]
fn test_new_relic_client_new_with_proxy_url_builds_successfully() {
    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.proxy_url = Some("http://proxy.internal:8080".to_string());

    // Must not panic — proves both the primary and classical DualTlsClient
    // builds succeed when a proxy is configured, and that the "already
    // logged" dedup (proxy_logged AtomicBool) doesn't log twice or panic
    // when invoked across both builder closures.
    let _client = NewRelicClient::new(&config);
}

#[test]
fn test_common_log_attrs_include_aws_log_group_derived_from_function_name() {
    let mut config = crate::config::ExtensionConfig::default();
    config.aws.function_name = "my-function".to_string();

    let client = NewRelicClient::new(&config);
    let common_json = client.get_or_build_common_json(&config, "arn:aws:lambda:us-east-1:123456789012:function:my-function");

    let parsed: serde_json::Value = serde_json::from_str(&common_json).expect("common attrs must be valid JSON");
    assert_eq!(parsed["aws.logGroup"], serde_json::json!("/aws/lambda/my-function"));
    // Sanity check: added alongside faas.name, not instead of it.
    assert_eq!(parsed["faas.name"], serde_json::json!("my-function"));
}

#[test]
fn test_common_log_attrs_omit_aws_log_group_when_function_name_unresolved() {
    // Default AwsConfig::function_name is "unknown" before registration completes.
    let config = crate::config::ExtensionConfig::default();

    let client = NewRelicClient::new(&config);
    let common_json = client.get_or_build_common_json(&config, "arn:aws:lambda:us-east-1:123456789012:function:placeholder");

    let parsed: serde_json::Value = serde_json::from_str(&common_json).expect("common attrs must be valid JSON");
    assert!(parsed.get("aws.logGroup").is_none());
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn test_common_log_attrs_include_aws_log_stream_when_captured_from_telemetry() {
    {
        let mut guard = crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
        *guard = Some("2026/09/07/[$LATEST]abcdef".to_string());
    }

    let mut config = crate::config::ExtensionConfig::default();
    config.aws.function_name = "my-function".to_string();

    let client = NewRelicClient::new(&config);
    let common_json = client.get_or_build_common_json(&config, "arn:aws:lambda:us-east-1:123456789012:function:log-stream-set");

    let parsed: serde_json::Value = serde_json::from_str(&common_json).expect("common attrs must be valid JSON");
    assert_eq!(parsed["aws.logStream"], serde_json::json!("2026/09/07/[$LATEST]abcdef"));

    let mut guard = crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
    *guard = None;
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn test_common_log_attrs_omit_aws_log_stream_when_not_yet_captured() {
    {
        let mut guard = crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
        *guard = None;
    }

    let mut config = crate::config::ExtensionConfig::default();
    config.aws.function_name = "my-function".to_string();

    let client = NewRelicClient::new(&config);
    let common_json = client.get_or_build_common_json(&config, "arn:aws:lambda:us-east-1:123456789012:function:log-stream-unset");

    let parsed: serde_json::Value = serde_json::from_str(&common_json).expect("common attrs must be valid JSON");
    assert!(parsed.get("aws.logStream").is_none());
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn test_common_log_attrs_per_arn_cache_locks_in_first_seen_log_stream() {
    // Regression/documentation test for a real limitation: get_or_build_common_json
    // early-returns from `cached_common_json_by_arn` before ever consulting
    // normal_log_stream::try_read() again. So despite aws.logStream being read
    // "fresh" on the code path that builds the JSON, once a given ARN's JSON is
    // cached (on the first call for that ARN) it is baked in for the rest of the
    // client's lifetime — a later change to the global does NOT get picked up by
    // a second call with the SAME ARN. This is the same accepted limitation the
    // aws.lambda.managedInstance.* attributes already have; this test locks in
    // that behavior for aws.logStream so a future maintainer doesn't mistake it
    // for a bug (or silently break the caching without noticing the behavior
    // change).
    {
        let mut guard = crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
        *guard = Some("2026/09/08/[$LATEST]first".to_string());
    }

    let mut config = crate::config::ExtensionConfig::default();
    config.aws.function_name = "my-function".to_string();
    let client = NewRelicClient::new(&config);
    let arn = "arn:aws:lambda:us-east-1:123456789012:function:same-arn-twice";

    let first_json = client.get_or_build_common_json(&config, arn);
    let first: serde_json::Value = serde_json::from_str(&first_json).expect("valid JSON");
    assert_eq!(first["aws.logStream"], serde_json::json!("2026/09/08/[$LATEST]first"));

    {
        let mut guard = crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
        *guard = Some("2026/09/08/[$LATEST]second".to_string());
    }

    let second_json = client.get_or_build_common_json(&config, arn);
    let second: serde_json::Value = serde_json::from_str(&second_json).expect("valid JSON");
    assert_eq!(
        second["aws.logStream"],
        serde_json::json!("2026/09/08/[$LATEST]first"),
        "per-ARN cache hit must return the ORIGINALLY cached value, not the updated global"
    );

    let mut guard = crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
    *guard = None;
}

// ========================================================================
// new_noop
// ========================================================================

#[test]
fn test_new_noop_creates_a_valid_client() {
    let client = NewRelicClient::new_noop();
    drop(client);
}

// ========================================================================
// send_logs guard paths (no network)
// ========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_empty_batch_returns_ok() {
    let config = crate::config::ExtensionConfig::default();
    let client = NewRelicClient::new(&config);
    let result = client
        .send_logs(&config, &[], "arn:aws:lambda:us-east-1:123456789012:function:f")
        .await;
    assert!(result.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_no_license_key_returns_ok() {
    let config = crate::config::ExtensionConfig::default();
    let client = NewRelicClient::new(&config);
    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 0,
        message: "hello".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let result = client
        .send_logs(&config, &batch, "arn:aws:lambda:us-east-1:123456789012:function:f")
        .await;
    assert!(result.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_empty_arn_returns_ok() {
    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    let client = NewRelicClient::new(&config);
    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 0,
        message: "hello".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let result = client.send_logs(&config, &batch, "").await;
    assert!(result.is_ok());
}

// ========================================================================
// send_agent_payload guard (no network)
// ========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_send_agent_payload_no_license_key_returns_ok() {
    let config = crate::config::ExtensionConfig::default();
    let client = NewRelicClient::new(&config);
    let result = client
        .send_agent_payload(&config, r#"{"test": true}"#)
        .await;
    assert!(result.is_ok());
}

// ========================================================================
// send_logs via send_payload_raw — wiremock network tests
// ========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_success_small_body() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.log_endpoint = mock.uri();
    let client = NewRelicClient::new(&config);

    // Small batch → body < 512 bytes → no gzip
    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 1000,
        message: "hi".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let result = client
        .send_logs(&config, &batch, "arn:aws:lambda:us-east-1:123456789012:function:f")
        .await;
    assert!(result.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_success_large_body_gzipped() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.log_endpoint = mock.uri();
    let client = NewRelicClient::new(&config);

    // 20 messages with long strings → body >= 512 bytes → gzip path
    let batch: Vec<crate::newrelic::payload::LogMessage> = (0..20)
        .map(|i| crate::newrelic::payload::LogMessage {
            timestamp: i,
            message: format!(
                "log message number {} with plenty of content to push the serialized body over the 512-byte gzip threshold",
                i
            ),
            attributes: serde_json::Map::new(),
        })
        .collect();
    let result = client
        .send_logs(
            &config,
            &batch,
            "arn:aws:lambda:us-east-1:123456789012:function:my-fn",
        )
        .await;
    assert!(result.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_client_error_returns_client_rejected() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(413).set_body_string("payload too large"))
        .mount(&mock)
        .await;

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.log_endpoint = mock.uri();
    let client = NewRelicClient::new(&config);

    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 0,
        message: "test".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let result = client
        .send_logs(&config, &batch, "arn:aws:lambda:us-east-1:123456789012:function:f")
        .await;
    assert!(
        matches!(result, Err(SendError::ClientRejected { status: 413 })),
        "expected ClientRejected(413), got {:?}",
        result
    );
}

/// NR-617743 plumbing test: a genuine connect failure during `send_logs`
/// must flip the process-global post-quantum TLS fallback flag — proving
/// `send_payload_raw`'s error branch actually wires into
/// `tls_fallback::classify_and_maybe_flip`, not just that the retry logic
/// itself handles network errors (already covered by the tests around it).
/// Can't exercise the full "classical client then succeeds" recovery here:
/// wiremock serves plain `http://`, so TLS/crypto config never engages —
/// that half is inherently only reproducible against a real TLS-inspecting
/// middlebox, not a local mock.
#[tokio::test(flavor = "current_thread")]
#[serial]
async fn test_send_logs_connect_failure_flips_post_quantum_tls_fallback_flag() {
    crate::newrelic::tls_fallback::reset_for_test();

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    // Nothing listens on port 1 — guaranteed connection refused, no live server needed.
    config.new_relic.log_endpoint = "http://127.0.0.1:1".to_string();
    let client = NewRelicClient::new(&config);

    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 0,
        message: "test".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let result = client
        .send_logs(&config, &batch, "arn:aws:lambda:us-east-1:123456789012:function:f")
        .await;

    assert!(matches!(result, Err(SendError::Network(_))));
    assert!(
        crate::newrelic::tls_fallback::is_classical_tls_active_for_test(),
        "a genuine connect failure during send_logs must flip the post-quantum TLS fallback flag"
    );
    crate::newrelic::tls_fallback::reset_for_test();
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_server_error_returns_server_exhausted() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock)
        .await;

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.log_endpoint = mock.uri();
    // Zero budget → retry_allowed returns false immediately
    config.new_relic.data_collection_timeout = Some(std::time::Duration::ZERO);
    let client = NewRelicClient::new(&config);

    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 0,
        message: "test".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let result = client
        .send_logs(&config, &batch, "arn:aws:lambda:us-east-1:123456789012:function:f")
        .await;
    assert!(
        matches!(result, Err(SendError::ServerExhausted { status: 503 })),
        "expected ServerExhausted(503), got {:?}",
        result
    );
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_logs_network_error_returns_network_err() {
    // Nothing listening on port 1; OS returns connection refused immediately.
    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.log_endpoint = "http://127.0.0.1:1".to_string();
    config.new_relic.data_collection_timeout = Some(std::time::Duration::ZERO);
    let client = NewRelicClient::new(&config);

    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 0,
        message: "test".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let result = client
        .send_logs(&config, &batch, "arn:aws:lambda:us-east-1:123456789012:function:f")
        .await;
    assert!(
        matches!(result, Err(SendError::Network(_))),
        "expected Network error, got {:?}",
        result
    );
}

// ========================================================================
// send_agent_payload — wiremock network tests
// ========================================================================

#[tokio::test(flavor = "current_thread")]
async fn test_send_agent_payload_success() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&mock)
        .await;

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.telemetry_endpoint = mock.uri();
    let client = NewRelicClient::new(&config);

    let result = client
        .send_agent_payload(&config, r#"{"agent":"payload"}"#)
        .await;
    assert!(result.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_agent_payload_client_error_not_retried() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&mock)
        .await;

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.telemetry_endpoint = mock.uri();
    let client = NewRelicClient::new(&config);

    // 4xx → warn and return Ok without retrying
    let result = client
        .send_agent_payload(&config, r#"{"agent":"payload"}"#)
        .await;
    assert!(result.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_agent_payload_server_error_exhausts_retries() {
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&mock)
        .await;

    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.telemetry_endpoint = mock.uri();
    config.new_relic.data_collection_timeout = Some(std::time::Duration::ZERO);
    let client = NewRelicClient::new(&config);

    // 5xx with zero budget → exhausted → warn and return Ok
    let result = client
        .send_agent_payload(&config, r#"{"agent":"payload"}"#)
        .await;
    assert!(result.is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn test_send_agent_payload_network_error_returns_err() {
    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.license_key = Some("test-key".to_string());
    config.new_relic.telemetry_endpoint = "http://127.0.0.1:1".to_string();
    config.new_relic.data_collection_timeout = Some(std::time::Duration::ZERO);
    let client = NewRelicClient::new(&config);

    let result = client
        .send_agent_payload(&config, r#"{"agent":"payload"}"#)
        .await;
    assert!(result.is_err(), "expected Err(reqwest::Error), got Ok");
}

// ========================================================================
// get_or_build_common_json — add_version_detail_tags branch
// ========================================================================

#[test]
fn test_get_or_build_common_json_with_version_tags() {
    let mut config = crate::config::ExtensionConfig::default();
    config.aws.function_name = "version-fn".to_string();
    config.new_relic.add_version_detail_tags = true;
    let client = NewRelicClient::new(&config);
    let json = client.get_or_build_common_json(
        &config,
        "arn:aws:lambda:us-east-1:123456789012:function:version-fn",
    );
    let parsed: serde_json::Value =
        serde_json::from_str(&json).expect("common attrs must be valid JSON");
    assert!(
        parsed.get("plugin").is_some(),
        "plugin attribute must be present; got: {}",
        json
    );
}

fn tier_config(apm: bool, tier: crate::send::SendTier) -> crate::config::ExtensionConfig {
    let mut config = crate::config::ExtensionConfig::default();
    config.new_relic.apm_lambda_mode = apm;
    config.extension.send_tier = tier;
    config
}

#[test]
fn send_timeout_is_500ms_in_the_high_tier() {
    let mut config = tier_config(true, crate::send::SendTier::High);
    assert_eq!(client_send_timeout(&config), std::time::Duration::from_millis(500));
    // NEW_RELIC_HTTP_TIMEOUT does not loosen the high-tier bound.
    config.new_relic.http_timeout = Some(std::time::Duration::from_secs(7));
    assert_eq!(client_send_timeout(&config), SEND_TIMEOUT);
    assert_eq!(crate::apm::collector::send_timeout_for(true), SEND_TIMEOUT);
}

#[test]
fn send_timeout_keeps_mains_values_in_the_default_tier_and_serverless_mode() {
    for config in [
        tier_config(true, crate::send::SendTier::Default),
        tier_config(false, crate::send::SendTier::Default),
        tier_config(false, crate::send::SendTier::High), // serverless ignores the tier
        crate::config::ExtensionConfig {
            deployment: crate::config::deployment::DeploymentContext::Lmi, // LMI has no high tier
            ..tier_config(true, crate::send::SendTier::High)
        },
    ] {
        assert_eq!(client_send_timeout(&config), std::time::Duration::from_millis(2400));
    }
    assert_eq!(crate::apm::collector::send_timeout_for(false), crate::config::DEFAULT_HTTP_TIMEOUT);
}

#[test]
fn send_timeout_honors_new_relic_http_timeout_in_serverless_mode() {
    let mut config = tier_config(false, crate::send::SendTier::Default);
    config.new_relic.http_timeout = Some(std::time::Duration::from_secs(7));
    assert_eq!(client_send_timeout(&config), std::time::Duration::from_secs(7));
}

#[test]
fn connect_timeout_is_mains_10s() {
    assert_eq!(CONNECT_TIMEOUT, std::time::Duration::from_secs(10));
}

/// 200 OK after 900 ms: longer than the high-tier SEND_TIMEOUT, far under main's values.
async fn slow_ok_server() -> wiremock::MockServer {
    let mock = wiremock::MockServer::start().await;
    wiremock::Mock::given(wiremock::matchers::method("POST"))
        .respond_with(wiremock::ResponseTemplate::new(200).set_delay(std::time::Duration::from_millis(900)))
        .mount(&mock)
        .await;
    mock
}

#[tokio::test]
#[serial]
async fn log_and_agent_payload_sends_apply_the_tier_timeout() {
    crate::newrelic::tls_fallback::reset_for_test();
    let mock = slow_ok_server().await;
    let batch = vec![crate::newrelic::payload::LogMessage {
        timestamp: 1000,
        message: "hi".to_string(),
        attributes: serde_json::Map::new(),
    }];
    let arn = "arn:aws:lambda:us-east-1:123456789012:function:f";
    for (tier, expect_ok) in [(crate::send::SendTier::Default, true), (crate::send::SendTier::High, false)] {
        let mut config = tier_config(true, tier);
        config.new_relic.license_key = Some("test-key".to_string());
        config.new_relic.log_endpoint = mock.uri();
        config.new_relic.telemetry_endpoint = mock.uri();
        let client = NewRelicClient::new(&config);
        let logs = client.send_logs_once(&config, &batch, arn).await;
        assert_eq!(logs.is_ok(), expect_ok, "{tier:?} logs: {logs:?}");
        let agent = client.send_agent_payload(&config, "{}").await;
        assert_eq!(agent.is_ok(), expect_ok, "{tier:?} agent payload: {agent:?}");
    }
    crate::newrelic::tls_fallback::reset_for_test();
}

#[test]
fn redact_secrets_masks_every_secret_and_drops_url_queries() {
    let body = "echo POST /agent_listener/invoke_raw_method?license_key=NRAK-SECRET123&run_id=RUN42 Api-Key: NRAK-SECRET123 NR-Session: RUN42";
    let out = redact_secrets(body, &["NRAK-SECRET123", "RUN42", ""]);
    assert!(!out.contains("NRAK-SECRET123") && !out.contains("RUN42") && !out.contains("license_key"), "leaked: {out}");
    assert_eq!(out, "echo POST /agent_listener/invoke_raw_method?[query removed] Api-Key: [REDACTED] NR-Session: [REDACTED]");
    // An altered (e.g. percent-encoded) key is still dropped with the query string.
    assert!(!redact_secrets("GET /x?license_key=NRAK%2DSECRET", &["NRAK-SECRET"]).contains("SECRET"));
    // percent-encoded form outside a query is masked too
    assert!(!redact_secrets("echo NRAK%2DSECRET%2Fx", &["NRAK-SECRET/x"]).contains("SECRET"));
    assert_eq!(redact_secrets("plain body", &[""]), "plain body");
}

#[test]
fn host_of_returns_host_and_port_only() {
    assert_eq!(host_of("https://collector.newrelic.com/agent_listener/invoke_raw_method?license_key=KEY#f"), "collector.newrelic.com");
    assert_eq!(host_of("http://127.0.0.1:9001/2020-01-01/extension/event/next"), "127.0.0.1:9001");
    assert_eq!(host_of("not a url"), "unknown host");
}

#[test]
fn bare_host_drops_scheme_credentials_and_path() {
    for (url, host) in [
        ("http://user:pass@proxy.internal:8080", "proxy.internal:8080"),
        ("https://admin:s3cret!@proxy:3128/path?x=1", "proxy:3128"),
        ("socks5://svc:P@$$w0rd@socks-proxy:1080", "socks-proxy:1080"),
        ("user:pass@proxy:8080", "proxy:8080"),
        ("user:pass@proxy:8080/x?u=http://y", "proxy:8080"),
        ("http://proxy:8080", "proxy:8080"),
        ("http://h:1/p?x=a@b", "h:1"),
        ("https://u:p@h:1/a@b#f@g", "h:1"),
    ] {
        assert_eq!(bare_host(url), host, "input {url}");
    }
}

#[test]
fn bare_host_never_returns_part_of_a_password_with_reserved_characters() {
    // An unencoded `/`, `?` or `#` in the password used to cut the authority early and log `user:pa`.
    for url in ["http://user:pa/ss@proxy:8080", "http://user:p?w@proxy", "http://user:pa#ss@proxy", "user:p/w@host:80"] {
        let out = bare_host(url);
        assert_eq!(out, "<unparseable URL>", "input {url}");
    }
}

#[tokio::test]
async fn error_chain_keeps_the_real_cause_without_the_url() {
    let err = reqwest::Client::new()
        .post("http://127.0.0.1:1/agent_listener/invoke_raw_method?license_key=SECRETKEY123")
        .send()
        .await
        .expect_err("closed port must fail");
    let chain = error_chain(&err.without_url());
    assert!(chain.to_lowercase().contains("refused"), "cause lost: {chain}");
    assert!(!chain.contains("SECRETKEY123") && !chain.contains("/agent_listener"), "url leaked: {chain}");
}

#[test]
fn error_chain_removes_urls_that_a_deeper_cause_embeds() {
    #[derive(Debug)]
    struct Inner;
    impl std::fmt::Display for Inner {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "proxy https://u:p@proxy.example:3128/x?license_key=K refused")
        }
    }
    impl std::error::Error for Inner {}
    #[derive(Debug)]
    struct Outer(Inner);
    impl std::fmt::Display for Outer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "error sending request")
        }
    }
    impl std::error::Error for Outer {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.0) }
    }
    let chain = error_chain(&Outer(Inner));
    assert!(chain.contains("refused") && !chain.contains("http") && !chain.contains("license_key"), "{chain}");
}

#[test]
fn empty_license_key_env_is_treated_as_unset() {
    assert_eq!(crate::config::clean_license_key(Some("  \n".to_string())), None);
    assert_eq!(crate::config::clean_license_key(Some(" k ".to_string())), Some("k".to_string()));
    assert_eq!(crate::config::clean_license_key(None), None);
}

#[test]
fn redact_secrets_masks_a_key_containing_slash_plus_and_equals() {
    // Base64-looking keys contain `/ + =`; a proxy may echo them raw, percent-encoded (upper or lower case),
    // or inside a query string.
    let key = "NRAK/ab+cd=ef==";
    for echoed in [
        "raw NRAK/ab+cd=ef== end",
        "enc NRAK%2Fab%2Bcd%3Def%3D%3D end",
        "enc NRAK%2fab%2bcd%3def%3d%3d end",
        "GET /x?license_key=NRAK%2Fab%2Bcd%3Def%3D%3D&run=1 HTTP/1.1",
    ] {
        let out = redact_secrets(echoed, &[key]);
        assert!(!out.contains("ab") && !out.contains("cd=") && !out.contains("%2B") && !out.contains("%2b"), "leaked: {echoed} -> {out}");
    }
}

#[test]
fn redact_secrets_masks_lowercase_percent_encoding() {
    assert!(!redact_secrets("echo NRAK%2fSECRET%3a1", &["NRAK/SECRET:1"]).contains("SECRET"));
}

#[test]
fn new_client_does_not_panic_on_a_license_key_with_invalid_header_characters() {
    // A key with a control or non-ASCII character used to panic at startup (HeaderValue::from_str().unwrap()).
    for bad in ["NRAK-abc\nxyz", "NRAK-\u{043a}\u{043b}\u{044e}\u{0447}"] {
        let mut cfg = ExtensionConfig::default();
        cfg.new_relic.license_key = Some(bad.to_string());
        let _client = NewRelicClient::new(&cfg); // must not panic
    }
}
