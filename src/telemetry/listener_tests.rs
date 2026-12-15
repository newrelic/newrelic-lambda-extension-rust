// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for telemetry listener
//!
//! Tests cover:
//! - TelemetryRecord deserialization
//! - TELEMETRY_CURRENT_REQUEST_ID updates from platform.start
//! - platform.runtimeDone handling
//! - platform.report routing (standard + APM mode)
//! - Race condition: rapid request_id overwriting

#[cfg(test)]
mod tests {
    use serial_test::serial;
    use crate::telemetry::listener::TelemetryRecord;
    use crate::request::TELEMETRY_CURRENT_REQUEST_ID;
    use crate::context::InvocationContext;

    /// Helper: clear telemetry-related global state
    fn clear_telemetry_state() {
        if let Ok(mut guard) = TELEMETRY_CURRENT_REQUEST_ID.lock() {
            *guard = None;
        }
    }

    // ========================================================================
    // TelemetryRecord deserialization tests
    // ========================================================================

    #[test]
    fn test_deserialize_platform_start_record() {
        let json = r#"{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.start",
            "record": {"requestId": "req-abc-123", "version": "$LATEST"}
        }"#;

        let record: TelemetryRecord = serde_json::from_str(json).expect("valid JSON");
        assert_eq!(record.record_type, "platform.start");

        let request_id = record.record.get("requestId")
            .and_then(|v| v.as_str())
            .expect("requestId");
        assert_eq!(request_id, "req-abc-123");
    }

    #[test]
    fn test_deserialize_function_log_record() {
        let json = r#"{
            "time": "2024-01-01T00:00:01Z",
            "type": "function",
            "record": "Hello from Lambda function!"
        }"#;

        let record: TelemetryRecord = serde_json::from_str(json).expect("valid JSON");
        assert_eq!(record.record_type, "function");
    }

    #[test]
    fn test_deserialize_platform_report_record() {
        let json = r#"{
            "time": "2024-01-01T00:00:02Z",
            "type": "platform.report",
            "record": {
                "requestId": "req-abc-123",
                "metrics": {
                    "durationMs": 100.5,
                    "billedDurationMs": 200,
                    "memorySizeMB": 128,
                    "maxMemoryUsedMB": 64
                }
            }
        }"#;

        let record: TelemetryRecord = serde_json::from_str(json).expect("valid JSON");
        assert_eq!(record.record_type, "platform.report");

        let metrics = record.record.get("metrics").expect("metrics");
        assert_eq!(metrics["durationMs"], 100.5);
    }

    #[test]
    fn test_deserialize_platform_runtime_done_record() {
        let json = r#"{
            "time": "2024-01-01T00:00:03Z",
            "type": "platform.runtimeDone",
            "record": {"requestId": "req-done-456", "status": "success"}
        }"#;

        let record: TelemetryRecord = serde_json::from_str(json).expect("valid JSON");
        assert_eq!(record.record_type, "platform.runtimeDone");

        let request_id = record.record.get("requestId")
            .and_then(|v| v.as_str())
            .expect("requestId");
        assert_eq!(request_id, "req-done-456");
    }

    #[test]
    fn test_deserialize_extension_log_record() {
        let json = r#"{
            "time": "2024-01-01T00:00:04Z",
            "type": "extension",
            "record": "Extension log message"
        }"#;

        let record: TelemetryRecord = serde_json::from_str(json).expect("valid JSON");
        assert_eq!(record.record_type, "extension");
    }

    #[test]
    fn test_deserialize_batch_of_records() {
        let json = r#"[
            {"time": "2024-01-01T00:00:00Z", "type": "platform.start", "record": {"requestId": "req-1"}},
            {"time": "2024-01-01T00:00:01Z", "type": "function", "record": "log line 1"},
            {"time": "2024-01-01T00:00:02Z", "type": "function", "record": "log line 2"},
            {"time": "2024-01-01T00:00:03Z", "type": "platform.runtimeDone", "record": {"requestId": "req-1"}}
        ]"#;

        let records: Vec<TelemetryRecord> = serde_json::from_str(json).expect("valid JSON array");
        assert_eq!(records.len(), 4);
        assert_eq!(records[0].record_type, "platform.start");
        assert_eq!(records[1].record_type, "function");
        assert_eq!(records[2].record_type, "function");
        assert_eq!(records[3].record_type, "platform.runtimeDone");
    }

    // ========================================================================
    // TELEMETRY_CURRENT_REQUEST_ID update tests
    // ========================================================================

    #[test]
    #[serial]
    fn test_platform_start_updates_telemetry_request_id() {
        clear_telemetry_state();

        // Simulate what handle_telemetry_request does on platform.start
        let record_json = serde_json::json!({"requestId": "platform-start-req-789"});

        if let Some(request_id_value) = record_json.get("requestId") {
            if let Some(request_id_str) = request_id_value.as_str() {
                if let Ok(mut telemetry_req) = TELEMETRY_CURRENT_REQUEST_ID.lock() {
                    *telemetry_req = Some(request_id_str.to_string());
                }
            }
        }

        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap().clone();
        assert_eq!(id, Some("platform-start-req-789".to_string()));

        clear_telemetry_state();
    }

    #[test]
    #[serial]
    fn test_platform_start_overwrites_previous_request_id() {
        clear_telemetry_state();

        // First platform.start
        {
            let mut guard = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap();
            *guard = Some("req-A".to_string());
        }

        // Second platform.start overwrites
        {
            let mut guard = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap();
            *guard = Some("req-B".to_string());
        }

        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap().clone();
        assert_eq!(id, Some("req-B".to_string()));

        clear_telemetry_state();
    }

    #[test]
    #[serial]
    fn test_platform_start_without_request_id_does_not_update() {
        clear_telemetry_state();

        // Set initial value
        {
            let mut guard = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap();
            *guard = Some("original-req".to_string());
        }

        // platform.start record without requestId
        let record_json = serde_json::json!({"version": "$LATEST"});

        // Same logic as handler: only updates if requestId exists
        if let Some(request_id_value) = record_json.get("requestId") {
            if let Some(request_id_str) = request_id_value.as_str() {
                if let Ok(mut telemetry_req) = TELEMETRY_CURRENT_REQUEST_ID.lock() {
                    *telemetry_req = Some(request_id_str.to_string());
                }
            }
        }

        // Should still have original value
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap().clone();
        assert_eq!(id, Some("original-req".to_string()));

        clear_telemetry_state();
    }

    // ========================================================================
    // HTTP listener integration tests
    // ========================================================================

    use std::sync::{Arc, Mutex};
    use crate::config::ExtensionConfig;
    use crate::newrelic::client::NewRelicClient;
    use crate::telemetry::listener::{
        bind_first_available, candidate_ports, setup_telemetry_listener, setup_telemetry_listener_on_port,
        start_listener_for_config, start_listener_or_degrade,
    };

    /// Helper: create default processors for listener tests
    fn create_test_processors() -> (
        Arc<crate::logs::processor::LogProcessor>,
        Arc<crate::platform::processor::PlatformProcessor>,
    ) {
        let config = Arc::new(ExtensionConfig::default());
        let newrelic_client = Arc::new(NewRelicClient::new(&config));
        let context = Arc::new(Mutex::new(InvocationContext::default()));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));

        let log_processor = Arc::new(crate::logs::processor::LogProcessor::new(
            newrelic_client.clone(),
            config.clone(),
            context.clone(),
            Some(apm_app),
        ));
        let platform_processor = Arc::new(crate::platform::processor::PlatformProcessor::new(
            newrelic_client,
            config,
            context,
            log_processor.clone(),
        ));

        (log_processor, platform_processor)
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_setup_telemetry_listener_returns_addr() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener should start");

        assert_ne!(addr.port(), 0, "Should bind to a real port");

        clear_telemetry_state();
    }

    fn hold_port() -> std::net::TcpListener {
        std::net::TcpListener::bind("0.0.0.0:0").expect("bind a local port")
    }

    /// A currently free port (tiny race window before it is bound again; fine for a test).
    fn free_port() -> u16 {
        hold_port().local_addr().expect("local address").port()
    }

    // The NR-643710 fix depends on the listener binding the exact port it is asked for,
    // so the subscription destination is identical after a restart.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_setup_telemetry_listener_on_port_binds_requested_port() {
        clear_telemetry_state();
        let (log_processor, platform_processor) = create_test_processors();
        let port = free_port();

        let addr = setup_telemetry_listener_on_port(port, log_processor, platform_processor, false, false)
            .await
            .expect("listener should bind the requested port");

        assert_eq!(addr.port(), port);
        clear_telemetry_state();
    }

    #[test]
    fn test_candidate_ports_default_range_is_ten_ports() {
        assert_eq!(candidate_ports(4243), (4243..=4252).collect::<Vec<u16>>());
    }

    #[test]
    fn test_candidate_ports_skips_lambda_reserved_port() {
        let ports = candidate_ports(8995);
        assert!(!ports.contains(&9001), "9001 is reserved by Lambda: {ports:?}");
        assert_eq!(ports.first(), Some(&8995));
        assert_eq!(ports.last(), Some(&9004));
    }

    #[test]
    fn test_candidate_ports_zero_means_os_assigned_only() {
        assert_eq!(candidate_ports(0), vec![0]);
    }

    #[test]
    fn test_candidate_ports_stops_at_max_port() {
        assert_eq!(candidate_ports(65534), vec![65534, 65535]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_bind_first_available_uses_next_port_when_first_is_taken() {
        let taken = hold_port();
        let taken_port = taken.local_addr().expect("local address").port();
        let free = free_port();

        let listener = bind_first_available(&[taken_port, free]).await.expect("should fall back");

        assert_eq!(listener.local_addr().expect("local address").port(), free);
        drop(taken);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_bind_first_available_prefers_first_port_when_free() {
        let first = free_port();
        let second = free_port();

        let listener = bind_first_available(&[first, second]).await.expect("should bind");

        assert_eq!(listener.local_addr().expect("local address").port(), first);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_bind_first_available_error_names_the_ports_when_all_taken() {
        let a = hold_port();
        let b = hold_port();
        let (pa, pb) = (a.local_addr().expect("local address").port(), b.local_addr().expect("local address").port());

        let err = bind_first_available(&[pa, pb]).await.expect_err("all ports are taken");

        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        let msg = err.to_string();
        assert!(msg.contains(&pa.to_string()) && msg.contains(&pb.to_string()), "error should name the ports: {msg}");
        drop((a, b));
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_setup_on_port_falls_back_to_next_port_when_requested_is_taken() {
        clear_telemetry_state();
        let (log_processor, platform_processor) = create_test_processors();
        let taken = loop {
            let candidate = hold_port();
            if candidate.local_addr().expect("local address").port() < 65000 {
                break candidate;
            }
        };
        let taken_port = taken.local_addr().expect("local address").port();

        let addr = setup_telemetry_listener_on_port(taken_port, log_processor, platform_processor, false, false)
            .await
            .expect("should fall back to a nearby port");

        assert_ne!(addr.port(), taken_port);
        assert!(addr.port() > taken_port && addr.port() < taken_port + 10);
        drop(taken);
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_bind_first_available_with_no_ports_is_an_error() {
        let err = bind_first_available(&[]).await.expect_err("nothing to try");

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_start_listener_for_config_binds_a_port_in_the_search_range() {
        clear_telemetry_state();
        crate::request::set_telemetry_api_unavailable(false);
        let (log_processor, platform_processor) = create_test_processors();
        let config = crate::config::ExtensionConfig::default();

        let addr = start_listener_for_config(&config, log_processor, platform_processor)
            .await
            .expect("a port in 4243-4252 should be free in tests");

        assert!((4243..=4252).contains(&addr.port()), "unexpected port {}", addr.port());
        assert!(!crate::request::telemetry_api_unavailable());
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_start_listener_or_degrade_returns_address_when_port_binds() {
        clear_telemetry_state();
        crate::request::set_telemetry_api_unavailable(false);
        let (log_processor, platform_processor) = create_test_processors();

        let addr = start_listener_or_degrade(0, log_processor, platform_processor, false, false).await;

        assert!(addr.is_some());
        assert!(!crate::request::telemetry_api_unavailable());
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_start_listener_or_degrade_marks_telemetry_api_unavailable_when_no_port_binds() {
        clear_telemetry_state();
        crate::request::set_telemetry_api_unavailable(false);
        let (log_processor, platform_processor) = create_test_processors();
        // 65535 has no fallback candidate; the bind fails whether or not we manage to hold it.
        let _held = std::net::TcpListener::bind("0.0.0.0:65535");

        let addr = start_listener_or_degrade(65535, log_processor, platform_processor, false, false).await;

        assert!(addr.is_none(), "no listener should be reported");
        let degraded = crate::request::telemetry_api_unavailable();
        crate::request::set_telemetry_api_unavailable(false);
        assert!(degraded, "degraded mode must be switched on");
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_start_via_http() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        // Send platform.start record
        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.start",
            "record": {"requestId": "http-req-123", "version": "$LATEST"}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        // Verify TELEMETRY_CURRENT_REQUEST_ID was updated
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert_eq!(id, Some("http-req-123".to_string()));

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_function_and_extension_logs_via_http() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([
            {"time": "2024-01-01T00:00:00Z", "type": "function", "record": "Hello from function"},
            {"time": "2024-01-01T00:00:01Z", "type": "extension", "record": "Extension log msg"}
        ]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    // The event's own metrics.durationMs is kept: it is what tells a 3 ms invocation from a
    // 25 ms one, which our arrival-time clock cannot (the Telemetry API delivers up to 25 ms late).
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_runtime_done_keeps_the_events_duration_ms() {
        clear_telemetry_state();
        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, false, false)
            .await
            .expect("listener");

        let body = serde_json::json!([
            {"time": "2024-01-01T00:00:00Z", "type": "platform.runtimeDone",
             "record": {"requestId": "dur-req-with", "status": "success",
                        "metrics": {"durationMs": 3.25, "producedBytes": 16}}},
            {"time": "2024-01-01T00:00:00Z", "type": "platform.runtimeDone",
             "record": {"requestId": "dur-req-without", "status": "failure"}}
        ]);
        let resp = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        assert_eq!(crate::request::get_runtime_done_duration_ms("dur-req-with"), Some(3.25));
        assert_eq!(crate::request::get_runtime_done_duration_ms("dur-req-without"), None);

        crate::request::cleanup_request_processing_state_internal("dur-req-with", false);
        crate::request::cleanup_request_processing_state_internal("dur-req-without", false);
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_runtime_done_via_http() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.runtimeDone",
            "record": {"requestId": "runtime-done-req", "status": "success"}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        // platform.runtimeDone should be handled without error
        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_report_standard_mode_pending() {
        clear_telemetry_state();

        // Create REQUEST_DATA entry so set_pending_report can store the report
        crate::request::REQUEST_DATA.insert("report-req-1".to_string(), crate::request::RequestData {
            context: std::sync::Arc::new(std::sync::Mutex::new(InvocationContext::default())),
            agent_buffer: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false, // standard mode
            false,
        )
        .await
        .expect("listener");

        // Send platform.report with full metrics
        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "report-req-1",
                "metrics": {
                    "durationMs": 100.5,
                    "billedDurationMs": 200,
                    "memorySizeMB": 128,
                    "maxMemoryUsedMB": 64
                }
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        // Small delay for async processing
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // In standard mode with no matching batch/buffer, report should be stored as pending
        {
            let pending = crate::request::get_pending_report("report-req-1");
            assert!(pending.is_some(), "Report should be stored as pending");
        }

        crate::request::REQUEST_DATA.clear();
        clear_telemetry_state();
    }

    // High tier: the listener must not send the report (that would delay the answer to Lambda,
    // and the next batch with runtimeDone in it); it keeps it for the next batch instead.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn high_tier_listener_keeps_the_report_for_the_next_batch_and_does_not_send_it() {
        clear_telemetry_state();
        let _ = crate::event_loop::take_stashed_reports("");
        crate::event_loop::set_reports_ride_the_batch(true);
        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, false).await.expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "report-high-1",
                "metrics": {"durationMs": 100.5, "billedDurationMs": 200, "memorySizeMB": 128, "maxMemoryUsedMB": 64}
            }
        }]);
        let resp = reqwest::Client::new()
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        let kept = crate::event_loop::take_stashed_reports("");
        assert_eq!(kept.len(), 1, "the report is kept for the next batch");
        assert_eq!(kept[0].request_id, "report-high-1");
        assert!(crate::request::get_pending_report("report-high-1").is_none(), "and not parked as a failed send");

        crate::event_loop::set_reports_ride_the_batch(false);
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_report_matches_batch_buffer() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        // Pre-populate AGENT_BATCH_BUFFER with an entry for this request
        crate::agent::batch::add_to_batch(
            "batch-report-req".to_string(),
            vec![1, 2, 3],
            None, // no report yet
            "arn:test".to_string(),
        );

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "batch-report-req",
                "metrics": {
                    "durationMs": 50.0,
                    "billedDurationMs": 100,
                    "memorySizeMB": 256,
                    "maxMemoryUsedMB": 128
                }
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // Report should be matched with the batched entry
        {
            if let Some(item) = crate::agent::batch::AGENT_BATCH_BUFFER.get("batch-report-req") {
                assert!(item.report_line.is_some(), "Report line should be set");
            }
        }

        crate::agent::batch::AGENT_BATCH_BUFFER.clear();
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_end_via_http() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.end",
            "record": {}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_unknown_type_via_http() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.initStart",
            "record": {"initializationType": "on-demand"}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_invalid_json_via_http() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        // Send invalid JSON
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .body("this is not valid json{{{")
            .header("content-type", "application/json")
            .send()
            .await
            .expect("send");

        // Should still return 200 (handler logs error but returns OK)
        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_mixed_batch_via_http() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        // Send a mixed batch of record types
        let body = serde_json::json!([
            {"time": "2024-01-01T00:00:00Z", "type": "platform.start", "record": {"requestId": "mixed-req"}},
            {"time": "2024-01-01T00:00:01Z", "type": "function", "record": "log line 1"},
            {"time": "2024-01-01T00:00:02Z", "type": "function", "record": "log line 2"},
            {"time": "2024-01-01T00:00:03Z", "type": "extension", "record": "ext log"},
            {"time": "2024-01-01T00:00:04Z", "type": "platform.runtimeDone", "record": {"requestId": "mixed-req", "status": "success"}}
        ]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // Verify platform.start updated the telemetry request ID
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert_eq!(id, Some("mixed-req".to_string()));

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_report_apm_mode() {
        clear_telemetry_state();

        // Create REQUEST_DATA entry so set_pending_report can store the report
        crate::request::REQUEST_DATA.insert("apm-report-req".to_string(), crate::request::RequestData {
            context: std::sync::Arc::new(std::sync::Mutex::new(InvocationContext::default())),
            agent_buffer: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            true, // APM mode
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "apm-report-req",
                "metrics": {
                    "durationMs": 75.0,
                    "billedDurationMs": 100,
                    "memorySizeMB": 512,
                    "maxMemoryUsedMB": 256
                }
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // In APM mode with no APM_APP, report should be stored as pending
        {
            let pending = crate::request::get_pending_report("apm-report-req");
            assert!(pending.is_some(), "APM mode: Report should be stored when APM app not ready");
        }

        crate::request::REQUEST_DATA.clear();
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_report_empty_request_buffer_stores_pending() {
        clear_telemetry_state();

        // REQUEST_DATA has the request but buffer is EMPTY
        let buffer = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Vec<u8>>::new()));
        crate::request::REQUEST_DATA.insert("empty-buf-req".to_string(), crate::request::RequestData {
            context: std::sync::Arc::new(std::sync::Mutex::new(InvocationContext::default())),
            agent_buffer: buffer,
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "empty-buf-req",
                "metrics": {
                    "durationMs": 50.0,
                    "billedDurationMs": 100,
                    "memorySizeMB": 128,
                    "maxMemoryUsedMB": 64
                }
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // Report should be stored as pending since buffer was empty
        {
            let pending = crate::request::get_pending_report("empty-buf-req");
            assert!(pending.is_some(), "Report should be stored as pending when buffer is empty");
        }

        crate::request::REQUEST_DATA.clear();
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_empty_telemetry_array() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        // Send empty array - exercises "No telemetry records processed" path
        let body = serde_json::json!([]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_start_without_string_request_id() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        // requestId is a number, not a string - should not update TELEMETRY_CURRENT_REQUEST_ID
        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.start",
            "record": {"requestId": 12345}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert!(id.is_none(), "Non-string requestId should not update telemetry request ID");

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_handle_platform_report_matches_request_buffer() {
        clear_telemetry_state();

        // Set up REQUEST_DATA with agent data and context for this request
        let buffer = std::sync::Arc::new(std::sync::Mutex::new(vec![vec![10, 20, 30]]));
        let ctx = std::sync::Arc::new(std::sync::Mutex::new(InvocationContext {
            request_id: "buf-report-req".to_string(),
            invoked_function_arn: "arn:aws:lambda:us-east-1:123:function:test-fn".to_string(),
            trace_id: None,
        }));
        crate::request::REQUEST_DATA.insert("buf-report-req".to_string(), crate::request::RequestData {
            context: ctx,
            agent_buffer: buffer,
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "buf-report-req",
                "metrics": {
                    "durationMs": 100.0,
                    "billedDurationMs": 200,
                    "memorySizeMB": 128,
                    "maxMemoryUsedMB": 64
                }
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // Agent data should have been moved to batch buffer
        {
            let batch_item = crate::agent::batch::AGENT_BATCH_BUFFER.get("buf-report-req");
            assert!(batch_item.is_some(), "Agent data should be moved to batch buffer");
            if let Some(item) = batch_item {
                assert!(item.report_line.is_some(), "Report line should be set");
            }
        }

        // Agent buffer should be cleared for this request (entry stays in consolidated map)
        {
            let buffer = crate::request::get_agent_buffer("buf-report-req").unwrap();
            assert!(
                buffer.lock().unwrap().is_empty(),
                "Buffer should be cleared after moving to batch"
            );
        }

        crate::agent::batch::AGENT_BATCH_BUFFER.clear();
        crate::request::REQUEST_DATA.clear();
        clear_telemetry_state();
    }

    // ========================================================================
    // Race condition and edge case tests
    // ========================================================================

    /// Rapid platform.start events should always leave the LAST request_id as current
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_rapid_platform_start_overwrites_correctly() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        // Send 10 platform.start events in a single batch (simulates rapid freeze/thaw)
        let records: Vec<serde_json::Value> = (0..10)
            .map(|i| {
                serde_json::json!({
                    "time": format!("2024-01-01T00:00:{:02}Z", i),
                    "type": "platform.start",
                    "record": {"requestId": format!("rapid-req-{}", i), "version": "$LATEST"}
                })
            })
            .collect();

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&records)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // Last request_id should win
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert_eq!(id, Some("rapid-req-9".to_string()));

        clear_telemetry_state();
    }

    /// platform.start + function logs in same batch — request_id should be set
    /// before function logs are processed (order within batch matters)
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_platform_start_before_function_logs_in_batch() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        // platform.start FIRST, then function logs — order matters
        let body = serde_json::json!([
            {"time": "2024-01-01T00:00:00Z", "type": "platform.start", "record": {"requestId": "ordered-req"}},
            {"time": "2024-01-01T00:00:01Z", "type": "function", "record": "Log line from ordered-req"},
            {"time": "2024-01-01T00:00:02Z", "type": "function", "record": "Another log line"}
        ]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // TELEMETRY_CURRENT_REQUEST_ID should be set to ordered-req
        // This ensures function logs get stamped with the correct request_id
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert_eq!(id, Some("ordered-req".to_string()));

        clear_telemetry_state();
    }

    /// platform.runtimeDone followed by new platform.start in same batch
    /// (simulates rapid invocation turnaround)
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_runtime_done_then_new_start_in_batch() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([
            {"time": "2024-01-01T00:00:00Z", "type": "platform.runtimeDone", "record": {"requestId": "req-old", "status": "success"}},
            {"time": "2024-01-01T00:00:01Z", "type": "platform.start", "record": {"requestId": "req-new", "version": "$LATEST"}}
        ]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // New platform.start should have updated the request_id
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert_eq!(id, Some("req-new".to_string()));

        clear_telemetry_state();
    }

    /// Concurrent HTTP requests to telemetry listener should not panic
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_concurrent_telemetry_requests() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let client = reqwest::Client::new();
        let url = format!("http://127.0.0.1:{}/", addr.port());

        // Fire 5 concurrent requests
        let mut handles = Vec::new();
        for i in 0..5 {
            let client_clone = client.clone();
            let url_clone = url.clone();
            handles.push(tokio::spawn(async move {
                let body = serde_json::json!([{
                    "time": "2024-01-01T00:00:00Z",
                    "type": "platform.start",
                    "record": {"requestId": format!("concurrent-{}", i)}
                }]);
                client_clone
                    .post(&url_clone)
                    .json(&body)
                    .send()
                    .await
                    .expect("send")
            }));
        }

        // All should succeed without panics
        for handle in handles {
            let resp = handle.await.expect("join");
            assert_eq!(resp.status(), 200);
        }

        // TELEMETRY_CURRENT_REQUEST_ID should have ONE of the request_ids (whichever won)
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert!(id.is_some(), "At least one request should have set the ID");

        clear_telemetry_state();
    }

    /// platform.report without requestId should not panic
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_platform_report_without_request_id() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "metrics": {
                    "durationMs": 50.0,
                    "billedDurationMs": 100,
                    "memorySizeMB": 128,
                    "maxMemoryUsedMB": 64
                }
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        // Should not panic — gracefully handles missing requestId
        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    /// platform.runtimeDone without requestId should not panic
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_runtime_done_without_request_id() {
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();

        let addr = setup_telemetry_listener(
            log_processor,
            platform_processor,
            false,
            false,
        )
        .await
        .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.runtimeDone",
            "record": {"status": "success"}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        // Should not panic
        assert_eq!(resp.status(), 200);

        clear_telemetry_state();
    }

    // ========================================================================
    // platform.initStart → managed-instance metadata capture (LMI)
    // ========================================================================

    /// Helper: clear the LMI metadata global so each test starts from a clean
    /// slate. Tests using this MUST be `#[serial]`.
    async fn clear_managed_instance_metadata() {
        let mut guard =
            crate::telemetry::managed_instance::MANAGED_INSTANCE_METADATA.write().await;
        *guard = None;
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_init_start_with_max_memory_populates_both_fields() {
        clear_telemetry_state();
        clear_managed_instance_metadata().await;

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        // Real LMI 2025-01-29 shape: instanceId AND instanceMaxMemory present.
        let body = serde_json::json!([{
            "time": "2026-05-29T11:00:00Z",
            "type": "platform.initStart",
            "record": {
                "initializationType": "lambda-managed-instances",
                "instanceId": "2026/05/29/test-fn[$LATEST]abc123",
                "instanceMaxMemory": 2147483648u64,
                "runtimeVersion": "python:3.14.v43"
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        let guard =
            crate::telemetry::managed_instance::MANAGED_INSTANCE_METADATA.read().await;
        let meta = guard.as_ref().expect("metadata should be populated");
        assert_eq!(meta.instance_id, "2026/05/29/test-fn[$LATEST]abc123");
        assert_eq!(meta.instance_max_memory, Some(2147483648));
        drop(guard);

        clear_managed_instance_metadata().await;
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_init_start_without_max_memory_populates_only_instance_id() {
        // instanceId present, instanceMaxMemory absent (AWS may omit it).
        clear_telemetry_state();
        clear_managed_instance_metadata().await;

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-05-29T11:00:00Z",
            "type": "platform.initStart",
            "record": {
                "initializationType": "lambda-managed-instances",
                "instanceId": "no-host-group-id"
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        let guard =
            crate::telemetry::managed_instance::MANAGED_INSTANCE_METADATA.read().await;
        let meta = guard.as_ref().expect("metadata should be populated");
        assert_eq!(meta.instance_id, "no-host-group-id");
        assert!(
            meta.instance_max_memory.is_none(),
            "instance_max_memory must be None when AWS omits it"
        );
        drop(guard);

        clear_managed_instance_metadata().await;
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_init_start_on_standard_lambda_leaves_metadata_none() {
        // Standard Lambda case: initStart fires but neither instanceId nor
        // instanceMaxMemory is in the record. Global must remain None so
        // attribute composition omits the LMI keys entirely.
        clear_telemetry_state();
        clear_managed_instance_metadata().await;

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, false, false)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-05-29T11:00:00Z",
            "type": "platform.initStart",
            "record": {
                "initializationType": "on-demand",
                "runtimeVersion": "python:3.14.v43"
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        let guard =
            crate::telemetry::managed_instance::MANAGED_INSTANCE_METADATA.read().await;
        assert!(
            guard.is_none(),
            "Standard Lambda initStart must not populate the LMI metadata global"
        );
        drop(guard);

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_init_start_on_standard_lambda_routes_instance_id_to_log_stream_not_managed_instance() {
        // Live-traffic regression: once subscribed on the 2025-01-29 schema, a
        // Standard Lambda `platform.initStart` record CAN carry an `instanceId`
        // field too (observed value: the CloudWatch log-stream name, not an
        // LMI host id) — contradicting the assumption that this field is
        // LMI-exclusive. On Standard Lambda this must be captured as the
        // best-effort `aws.logStream` source (telemetry::normal_log_stream),
        // NOT mislabeled as `aws.lambda.managedInstance.instanceId` — gated on
        // `is_lmi` (DeploymentContext), never on field presence alone.
        clear_telemetry_state();
        clear_managed_instance_metadata().await;
        {
            let mut guard =
                crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
            *guard = None;
        }

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, false, false)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-05-29T11:00:00Z",
            "type": "platform.initStart",
            "record": {
                "initializationType": "on-demand",
                "instanceId": "2026/09/08/[$LATEST]659ab15eb262490bbfb175940fb0a786",
                "instanceMaxMemory": 268_435_456u64,
                "runtimeVersion": "nodejs:22.mainline.v98"
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        let guard =
            crate::telemetry::managed_instance::MANAGED_INSTANCE_METADATA.read().await;
        assert!(
            guard.is_none(),
            "Standard Lambda must not populate the LMI managed-instance global"
        );
        drop(guard);

        assert_eq!(
            crate::telemetry::normal_log_stream::try_read(),
            Some("2026/09/08/[$LATEST]659ab15eb262490bbfb175940fb0a786".to_string()),
            "Standard Lambda must capture instanceId as the best-effort log stream"
        );

        let mut guard =
            crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
        *guard = None;
        drop(guard);
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_init_start_on_lmi_does_not_populate_normal_log_stream() {
        // The inverse of the test above: LMI's instanceId is a host id, not a
        // log stream — it must never leak into the Standard-Lambda-only global.
        clear_telemetry_state();
        clear_managed_instance_metadata().await;
        {
            let mut guard =
                crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
            *guard = None;
        }

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-05-29T11:00:00Z",
            "type": "platform.initStart",
            "record": {
                "initializationType": "lambda-managed-instances",
                "instanceId": "lmi-host-abc123",
                "instanceMaxMemory": 2_147_483_648u64
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        assert_eq!(
            crate::telemetry::normal_log_stream::try_read(),
            None,
            "LMI's instanceId must not be routed into the Standard-Lambda log-stream global"
        );

        clear_managed_instance_metadata().await;
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_init_start_on_standard_lambda_ignores_empty_string_instance_id() {
        // Mirrors extract_managed_instance_metadata's empty-string guard on the
        // LMI side (managed_instance_tests.rs) — the Standard-Lambda branch has
        // its own `.filter(|s| !s.is_empty())` that needs the same coverage.
        clear_telemetry_state();
        {
            let mut guard =
                crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM.write().await;
            *guard = None;
        }

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, false, false)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-05-29T11:00:00Z",
            "type": "platform.initStart",
            "record": {
                "initializationType": "on-demand",
                "instanceId": "",
                "runtimeVersion": "nodejs:22.mainline.v98"
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        assert_eq!(
            crate::telemetry::normal_log_stream::try_read(),
            None,
            "an empty-string instanceId must not populate the log-stream global"
        );

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_init_start_does_not_break_other_records_in_same_batch() {
        // initStart should not short-circuit subsequent records in the batch.
        // Send initStart followed by platform.start and assert the request_id
        // tracking still updates.
        clear_telemetry_state();
        clear_managed_instance_metadata().await;

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([
            {
                "time": "2026-05-29T11:00:00Z",
                "type": "platform.initStart",
                "record": {
                    "instanceId": "batch-test-id",
                    "instanceMaxMemory": 1073741824u64
                }
            },
            {
                "time": "2026-05-29T11:00:01Z",
                "type": "platform.start",
                "record": {"requestId": "after-init-req", "version": "$LATEST"}
            }
        ]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        // Both side effects must have fired.
        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().expect("lock").clone();
        assert_eq!(id, Some("after-init-req".to_string()));

        let guard =
            crate::telemetry::managed_instance::MANAGED_INSTANCE_METADATA.read().await;
        assert_eq!(
            guard.as_ref().map(|m| m.instance_id.as_str()),
            Some("batch-test-id")
        );
        drop(guard);

        clear_managed_instance_metadata().await;
        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_try_read_metadata_returns_populated_value_for_attribute_sites() {
        // Regression guard: the three attribute-composition sites (logs,
        // newrelic client, apm metric converter) all read via try_read_metadata.
        // Confirm that path returns Some after a successful initStart capture.
        clear_telemetry_state();
        clear_managed_instance_metadata().await;

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-05-29T11:00:00Z",
            "type": "platform.initStart",
            "record": {
                "instanceId": "attr-site-id",
                "instanceMaxMemory": 2147483648u64
            }
        }]);

        let client = reqwest::Client::new();
        client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        // Give the async write a moment to land on this single-threaded runtime.
        tokio::task::yield_now().await;

        let meta = crate::telemetry::managed_instance::try_read_metadata()
            .expect("attribute sites must observe the metadata");
        assert_eq!(meta.instance_id, "attr-site-id");
        assert_eq!(meta.instance_max_memory, Some(2147483648));

        clear_managed_instance_metadata().await;
        clear_telemetry_state();
    }

    // ========================================================================
    // LMI dual-mode invariant tests (per LMI_SUPPORT.md §5)
    // ========================================================================

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_lmi_platform_report_returns_ok_without_apm_app() {
        // LMI + APM mode: platform.report arrives, APM_APP is None (not yet connected).
        // drain_lmi_request_on_report is gated on `if let Some(ref app)` so it is
        // skipped; the report is stored for retry. Must complete with 200 and no panic.
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();
        // is_apm_mode=true, is_lmi=true
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-06-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "lmi-report-no-app-001",
                "metrics": {"durationMs": 45.0}
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200, "LMI platform.report must return 200 even without APM_APP");

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_lmi_platform_start_creates_request_slot() {
        // LMI + APM mode: platform.start must create a request slot so the per-report
        // drain has somewhere to look for buffered agent payloads.
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-06-01T00:00:00Z",
            "type": "platform.start",
            "record": {"requestId": "lmi-slot-req-001", "version": "$LATEST"}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200);

        // Verify the slot was created so drain_lmi_request_on_report can find the buffer.
        assert!(
            crate::request::get_agent_buffer("lmi-slot-req-001").is_some(),
            "platform.start under LMI must create a request buffer slot"
        );

        clear_telemetry_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_normal_lambda_platform_report_does_not_drain_on_report() {
        // Normal Lambda (is_lmi=false, is_apm_mode=true): platform.report must NOT
        // attempt the LMI drain path. APM_APP=None, so the report is simply stored.
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();
        // is_apm_mode=true, is_lmi=false — Normal Lambda APM
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, false)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-06-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": "normal-apm-report-001",
                "metrics": {"durationMs": 100.0, "billedDurationMs": 100, "memorySizeMB": 128, "maxMemoryUsedMB": 64}
            }
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200, "Normal Lambda APM platform.report must return 200");

        clear_telemetry_state();
    }

    /// LMI + APM: when a buffer slot has payloads and APM_APP is populated,
    /// platform.report must drain (take) those payloads from the slot.
    /// The payloads reach `process_agent_payload` which silently no-ops on
    /// non-`[` bytes, so the slot ends up empty regardless of network.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_lmi_platform_report_drains_agent_buffer_when_app_present() {
        use reqwest::Client as ReqwestClient;
        use std::sync::Arc;
        use std::time::Duration;
        use crate::config::{ExtensionConfig, deployment::DeploymentContext};
        use crate::request::{ensure_lmi_request_slot, get_agent_buffer};

        clear_telemetry_state();
        crate::request::clear_request_state_for_test();

        let request_id = "lmi-drain-with-app-001";

        // ── 1. Populate APM_APP with a fake app (unreachable host, short timeout) ──
        {
            let fake_app = crate::apm::ApmApp {
                run_id: "drain-run-id".to_string(),
                entity_guid: "drain-entity-guid".to_string(),
                app_name: "test-app".to_string(),
                collector_host: "http://unreachable.invalid.test".to_string(),
                license_key: "fake-license-for-drain-test".to_string(),
                metric_endpoint: "http://metric.invalid.test/metric/v1".to_string(),
                client: crate::newrelic::tls_fallback::DualTlsClient::build(|| {
                    ReqwestClient::builder().timeout(Duration::from_millis(50))
                }),
                deployment: DeploymentContext::Lmi,
            };
            let mut guard = crate::APM_APP.write().await;
            *guard = Some(fake_app);
        }

        // ── 2. Create LMI slot and pre-load sentinel bytes ──
        ensure_lmi_request_slot(request_id);
        if let Some(buf) = get_agent_buffer(request_id) {
            let mut guard = buf.lock().unwrap();
            guard.push(b"sentinel-payload-1".to_vec());
            guard.push(b"sentinel-payload-2".to_vec());
        }
        assert_eq!(
            get_agent_buffer(request_id).map(|b| b.lock().unwrap().len()).unwrap_or(0),
            2,
            "pre-condition: 2 payloads in buffer before report"
        );

        // ── 3. Start LMI listener and POST platform.report ──
        // Use LMI deployment context so convert_platform_report_to_log_line
        // accepts a stripped report (only durationMs required under LMI).
        let mut cfg = ExtensionConfig::default();
        cfg.deployment = DeploymentContext::Lmi;
        let config = Arc::new(cfg);
        let nr_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let context = Arc::new(std::sync::Mutex::new(crate::context::InvocationContext::default()));
        let log_processor = Arc::new(crate::logs::processor::LogProcessor::new(
            nr_client.clone(), config.clone(), context.clone(), None,
        ));
        let platform_processor = Arc::new(crate::platform::processor::PlatformProcessor::new(
            nr_client, config, context, log_processor.clone(),
        ));
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2026-07-01T00:00:00Z",
            "type": "platform.report",
            "record": {
                "requestId": request_id,
                "metrics": {"durationMs": 55.5}
            }
        }]);
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");
        assert_eq!(resp.status(), 200, "LMI platform.report with APM_APP must return 200");

        // ── 4. Buffer must now be drained (taken) ──
        let remaining = get_agent_buffer(request_id)
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);
        assert_eq!(remaining, 0, "drain_lmi_request_on_report must empty the buffer slot");

        // ── 5. Clean up APM_APP ──
        {
            let mut guard = crate::APM_APP.write().await;
            *guard = None;
        }
        crate::request::clear_request_state_for_test();
        clear_telemetry_state();
    }

    // ========================================================================
    // platform.initReport — LMI_COLD_START_SEEN tests
    // ========================================================================

    /// Helper: reset the LMI cold-start flag between tests that touch it.
    fn reset_lmi_cold_start_seen() {
        crate::LMI_COLD_START_SEEN.store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// Under LMI (`is_lmi=true`), receiving `platform.initReport` must set
    /// `LMI_COLD_START_SEEN` so that the next heartbeat can trigger version tagging.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn lmi_cold_start_seen_set_when_lmi_receives_init_report() {
        reset_lmi_cold_start_seen();
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.initReport",
            "record": {"initializationType": "on-demand", "metrics": {"initDurationMs": 120.0}}
        }]);

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert_eq!(resp.status(), 200);
        assert!(
            crate::LMI_COLD_START_SEEN.load(std::sync::atomic::Ordering::Relaxed),
            "platform.initReport must set LMI_COLD_START_SEEN=true on LMI"
        );

        reset_lmi_cold_start_seen();
        clear_telemetry_state();
    }

    /// On Normal Lambda (`is_lmi=false`), `platform.initReport` must NOT set
    /// `LMI_COLD_START_SEEN` — the flag is LMI-only.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn lmi_cold_start_seen_not_set_when_normal_lambda_receives_init_report() {
        reset_lmi_cold_start_seen();
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();
        // is_lmi = false → Normal Lambda path
        let addr = setup_telemetry_listener(log_processor, platform_processor, false, false)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.initReport",
            "record": {"initializationType": "on-demand", "metrics": {"initDurationMs": 80.0}}
        }]);

        let client = reqwest::Client::new();
        let _ = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert!(
            !crate::LMI_COLD_START_SEEN.load(std::sync::atomic::Ordering::Relaxed),
            "platform.initReport must NOT set LMI_COLD_START_SEEN on Normal Lambda"
        );

        reset_lmi_cold_start_seen();
        clear_telemetry_state();
    }

    /// `platform.start` must NOT set `LMI_COLD_START_SEEN` — only `platform.initReport`
    /// is the cold-start signal under LMI.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn lmi_cold_start_seen_not_set_by_platform_start() {
        reset_lmi_cold_start_seen();
        clear_telemetry_state();

        let (log_processor, platform_processor) = create_test_processors();
        let addr = setup_telemetry_listener(log_processor, platform_processor, true, true)
            .await
            .expect("listener");

        let body = serde_json::json!([{
            "time": "2024-01-01T00:00:00Z",
            "type": "platform.start",
            "record": {"requestId": "req-lmi-123", "version": "$LATEST"}
        }]);

        let client = reqwest::Client::new();
        let _ = client
            .post(format!("http://127.0.0.1:{}/", addr.port()))
            .json(&body)
            .send()
            .await
            .expect("send");

        assert!(
            !crate::LMI_COLD_START_SEEN.load(std::sync::atomic::Ordering::Relaxed),
            "platform.start must NOT set LMI_COLD_START_SEEN (only platform.initReport does)"
        );

        reset_lmi_cold_start_seen();
        clear_telemetry_state();
    }
}

#[cfg(test)]
mod busy_time_tests {
    use crate::telemetry::listener::busy_ms_within;
    use chrono::{DateTime, TimeZone, Utc};

    fn at(ms: i64) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(1_700_000_000_000 + ms).unwrap()
    }

    #[test]
    fn counts_only_the_part_of_each_batch_inside_the_window() {
        // batches handled at 0-100, 150-300 and 900-950; window 50..200
        let batches = [(at(0), at(100)), (at(150), at(300)), (at(900), at(950))];
        assert_eq!(busy_ms_within(&batches, at(50), at(200)), 50 + 50);
    }

    #[test]
    fn overlapping_batches_are_counted_once() {
        let batches = [(at(0), at(200)), (at(100), at(300))];
        assert_eq!(busy_ms_within(&batches, at(0), at(300)), 300);
    }

    #[test]
    fn an_idle_listener_has_no_busy_time() {
        let batches = [(at(0), at(10))];
        assert_eq!(busy_ms_within(&batches, at(100), at(400)), 0);
        assert_eq!(busy_ms_within(&[], at(0), at(400)), 0);
    }

    #[test]
    fn an_empty_or_backwards_window_is_zero() {
        let batches = [(at(0), at(500))];
        assert_eq!(busy_ms_within(&batches, at(300), at(300)), 0);
        assert_eq!(busy_ms_within(&batches, at(400), at(300)), 0);
    }

// ── default tier: a platform.report is sent in the background and kept for retry on failure ──

#[tokio::test]
#[serial_test::serial]
async fn a_report_whose_background_send_cannot_run_is_kept_for_retry() {
    use crate::request::{get_pending_report, remove_pending_report};
    *crate::APM_APP.write().await = None; // no APM session: the send cannot be made
    let id = "bg-report-no-app";
    crate::request::ensure_lmi_request_slot(id); // the request exists from its INVOKE in real flows
    remove_pending_report(id);

    crate::telemetry::listener::send_platform_report_in_background(
        id.to_string(),
        "REPORT line".to_string(),
        "arn:test".to_string(),
    )
    .await;

    assert_eq!(get_pending_report(id).as_deref(), Some("REPORT line"), "kept so a later invoke retries it");
    crate::request::cleanup_request_processing_state_internal(id, false);
}

    // ── Circuit breaker on the default tier's background platform.report send ─────────────

    use serial_test::serial;

    const BREAKER_REPORT: &str =
        "REPORT RequestId: lbrk-1 Duration: 150.5 ms Billed Duration: 200 ms Memory Size: 128 MB Max Memory Used: 64 MB";

    fn breaker_n() -> u32 {
        crate::event_loop::DEFAULT_BREAKER.threshold()
    }

    /// Bring the default-tier Metric API breaker back to Closed with no failures counted, from
    /// any state. A Closed breaker can still carry an earlier test's failures; a success clears them.
    fn close_metric_breaker() {
        use crate::send::{BreakerState, CircuitBreaker, SendKind, SendOutcome};
        let breaker = &crate::event_loop::DEFAULT_BREAKER;
        for _ in 0..500 {
            match breaker.state(SendKind::MetricApi) {
                BreakerState::Closed => {
                    return breaker.record_result(SendKind::MetricApi, crate::send::SendPermit::Normal, SendOutcome::Success)
                }
                BreakerState::Open => {
                    let _ = breaker.allow_send(SendKind::MetricApi);
                }
                BreakerState::HalfOpen => breaker.record_result(SendKind::MetricApi, crate::send::SendPermit::Probe, SendOutcome::Success),
            }
        }
        panic!("could not close the Metric API breaker");
    }

    fn fail_metric_breaker(times: u32) {
        use crate::send::{CircuitBreaker, SendKind, SendOutcome};
        for _ in 0..times {
            crate::event_loop::DEFAULT_BREAKER.record_result(SendKind::MetricApi, crate::send::SendPermit::Normal, SendOutcome::Failure);
        }
    }

    fn clear_metric_buffer() {
        if let Ok(mut b) = crate::apm::metric_api_buffer::FAILED_METRIC_API_BUFFER.lock() {
            b.clear();
        }
    }

    /// Clears the global APM session when a test ends, even if one of its assertions fails.
    struct ClearSessionOnDrop;

    impl Drop for ClearSessionOnDrop {
        fn drop(&mut self) {
            if let Ok(mut session) = crate::APM_APP.try_write() {
                *session = None;
            }
        }
    }

    /// An APM session whose Metric API is the mock server, installed as the global session.
    async fn install_session_with_metric_server(status: u16) -> wiremock::MockServer {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(status))
            .mount(&server)
            .await;
        let app = crate::apm::ApmApp {
            run_id: "test-run-id".to_string(),
            entity_guid: "test-entity-guid".to_string(),
            app_name: "test-app-name".to_string(),
            collector_host: "127.0.0.1:1".to_string(),
            license_key: "test-license-key".to_string(),
            metric_endpoint: format!("{}/metrics", server.uri()),
            client: crate::newrelic::tls_fallback::test_client(),
            deployment: crate::config::deployment::DeploymentContext::Normal {
                mode: crate::config::deployment::TelemetryMode::Apm,
            },
        };
        *crate::APM_APP.write().await = Some(app);
        server
    }

    #[tokio::test]
    #[serial]
    async fn background_report_is_buffered_not_sent_while_the_metric_api_breaker_is_open() {
        use crate::send::{CircuitBreaker, SendKind};
        close_metric_breaker();
        fail_metric_breaker(breaker_n());
        clear_metric_buffer();
        let server = install_session_with_metric_server(202).await;
        let _clear = ClearSessionOnDrop;

        crate::telemetry::listener::send_platform_report_in_background(
            "lbrk-1".to_string(),
            BREAKER_REPORT.to_string(),
            "arn:test".to_string(),
        )
        .await;

        assert_eq!(server.received_requests().await.unwrap().len(), 0, "nothing was sent");
        assert!(crate::event_loop::DEFAULT_BREAKER.allow_send(SendKind::MetricApi).is_none(), "the call used one skip");

        *crate::APM_APP.write().await = None;
        clear_metric_buffer();
        close_metric_breaker();
    }

    #[tokio::test]
    #[serial]
    async fn background_report_success_keeps_the_metric_api_breaker_closed() {
        use crate::send::{BreakerState, CircuitBreaker, SendKind};
        close_metric_breaker();
        fail_metric_breaker(breaker_n() - 1);
        clear_metric_buffer();
        let server = install_session_with_metric_server(202).await;
        let _clear = ClearSessionOnDrop;

        crate::telemetry::listener::send_platform_report_in_background(
            "lbrk-1".to_string(),
            BREAKER_REPORT.to_string(),
            "arn:test".to_string(),
        )
        .await;

        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        // A success resets the count, so it takes N more failures to open it again.
        fail_metric_breaker(breaker_n() - 1);
        assert_eq!(crate::event_loop::DEFAULT_BREAKER.state(SendKind::MetricApi), BreakerState::Closed);

        *crate::APM_APP.write().await = None;
        close_metric_breaker();
    }

    #[tokio::test]
    #[serial]
    async fn background_report_failure_counts_and_opens_the_metric_api_breaker() {
        use crate::send::{BreakerState, CircuitBreaker, SendKind};
        close_metric_breaker();
        fail_metric_breaker(breaker_n() - 1);
        clear_metric_buffer();
        let server = install_session_with_metric_server(503).await;
        let _clear = ClearSessionOnDrop;

        crate::telemetry::listener::send_platform_report_in_background(
            "lbrk-1".to_string(),
            BREAKER_REPORT.to_string(),
            "arn:test".to_string(),
        )
        .await;

        assert_eq!(server.received_requests().await.unwrap().len(), 1);
        assert_eq!(
            crate::event_loop::DEFAULT_BREAKER.state(SendKind::MetricApi),
            BreakerState::Open,
            "the failed send is the Nth failure in a row"
        );

        *crate::APM_APP.write().await = None;
        clear_metric_buffer();
        close_metric_breaker();
    }
}

#[cfg(test)]
mod telemetry_port_tests {
    use crate::telemetry::listener::telemetry_port;
    use serial_test::serial;

    #[test]
    #[serial]
    fn telemetry_port_defaults_and_rejects_bad_values() {
        // single test mutating the env var to avoid cross-test races
        std::env::remove_var("NEW_RELIC_EXTENSION_TELEMETRY_PORT");
        assert_eq!(telemetry_port(), 4243);
        std::env::set_var("NEW_RELIC_EXTENSION_TELEMETRY_PORT", "5000");
        assert_eq!(telemetry_port(), 5000);
        for bad in ["9001", "0", "80", "1024", "abc", "70000"] {
            std::env::set_var("NEW_RELIC_EXTENSION_TELEMETRY_PORT", bad);
            assert_eq!(telemetry_port(), 4243, "{bad}");
        }
        std::env::remove_var("NEW_RELIC_EXTENSION_TELEMETRY_PORT");
    }
}
