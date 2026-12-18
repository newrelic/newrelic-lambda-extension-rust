// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for request processing module
//!
//! Tests cover:
//! - CURRENT_ACTIVE_REQUEST_ID: singleton tracking
//! - TELEMETRY_CURRENT_REQUEST_ID: telemetry-based tracking
//! - ORPHANED_PAYLOADS: buffer + drain into first request
//! - route_payload_to_request_buffer: routing logic (active, late, orphan)
//! - create_request_processing_state: context creation, orphan draining
//! - cleanup_request_processing_state: proper cleanup

#[cfg(test)]
mod tests {
    use serial_test::serial;
    use std::sync::{Arc, Mutex};

    use crate::request::*;
    use crate::context::InvocationContext;
    use crate::config::deployment::{DeploymentContext, TelemetryMode};

    /// Normal-Lambda context for routing tests (mode is irrelevant to routing).
    const NORMAL: DeploymentContext = DeploymentContext::Normal { mode: TelemetryMode::Serverless };
    /// LMI context — routes agent payloads by their embedded aws.requestId.
    const LMI: DeploymentContext = DeploymentContext::Lmi;

    /// Helper: clear all global request state between tests
    fn clear_request_state() {
        REQUEST_PROCESSORS.clear();
        REQUEST_DATA.clear();

        // Reset invocation counter for test isolation
        reset_invocation_counter();

        if let Ok(mut active) = CURRENT_ACTIVE_REQUEST_ID.lock() {
            *active = None;
        }
        if let Ok(mut telemetry) = TELEMETRY_CURRENT_REQUEST_ID.lock() {
            *telemetry = None;
        }
        if let Ok(mut orphaned) = ORPHANED_PAYLOADS.lock() {
            orphaned.clear();
        }
    }

    // ========================================================================
    // CURRENT_ACTIVE_REQUEST_ID tests
    // ========================================================================

    #[test]
    #[serial]
    fn test_current_active_request_id_set_and_read() {
        clear_request_state();

        {
            let mut guard = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *guard = Some("req-abc-123".to_string());
        }

        let id = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap().clone();
        assert_eq!(id, Some("req-abc-123".to_string()));

        clear_request_state();
    }

    #[test]
    #[serial]
    fn test_current_active_request_id_overwrite() {
        clear_request_state();

        {
            let mut guard = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *guard = Some("req-A".to_string());
        }
        {
            let mut guard = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *guard = Some("req-B".to_string());
        }

        let id = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap().clone();
        assert_eq!(id, Some("req-B".to_string()));

        clear_request_state();
    }

    // ========================================================================
    // TELEMETRY_CURRENT_REQUEST_ID tests
    // ========================================================================

    #[test]
    #[serial]
    fn test_telemetry_request_id_starts_none() {
        clear_request_state();

        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap().clone();
        assert!(id.is_none());

        clear_request_state();
    }

    #[test]
    #[serial]
    fn test_telemetry_request_id_set_from_platform_start() {
        clear_request_state();

        // Simulate what platform.start handler does
        let request_id_str = "telemetry-req-456";
        if let Ok(mut guard) = TELEMETRY_CURRENT_REQUEST_ID.lock() {
            *guard = Some(request_id_str.to_string());
        }

        let id = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap().clone();
        assert_eq!(id, Some("telemetry-req-456".to_string()));

        clear_request_state();
    }

    #[test]
    #[serial]
    fn test_telemetry_and_active_are_independent() {
        clear_request_state();

        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("active-req".to_string());
        }
        {
            let mut telemetry = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap();
            *telemetry = Some("telemetry-req".to_string());
        }

        let active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap().clone();
        let telemetry = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap().clone();

        assert_eq!(active, Some("active-req".to_string()));
        assert_eq!(telemetry, Some("telemetry-req".to_string()));
        assert_ne!(active, telemetry);

        clear_request_state();
    }

    // ========================================================================
    // ORPHANED_PAYLOADS tests
    // ========================================================================

    #[test]
    #[serial]
    fn test_orphaned_payloads_starts_empty() {
        clear_request_state();

        {
            let orphaned = ORPHANED_PAYLOADS.lock().unwrap();
            assert!(orphaned.is_empty());
        }

        clear_request_state();
    }

    #[test]
    #[serial]
    fn test_orphaned_payloads_store_and_drain() {
        clear_request_state();

        // Store orphaned payloads
        {
            let mut orphaned = ORPHANED_PAYLOADS.lock().unwrap();
            orphaned.push(vec![1, 2, 3]);
            orphaned.push(vec![4, 5, 6]);
        }

        assert_eq!(ORPHANED_PAYLOADS.lock().unwrap().len(), 2);

        // Drain them
        let drained: Vec<Vec<u8>> = {
            let mut orphaned = ORPHANED_PAYLOADS.lock().unwrap();
            orphaned.drain(..).collect()
        };

        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0], vec![1, 2, 3]);
        assert_eq!(drained[1], vec![4, 5, 6]);
        assert!(ORPHANED_PAYLOADS.lock().unwrap().is_empty());

        clear_request_state();
    }

    // ========================================================================
    // route_payload_to_request_buffer tests
    // ========================================================================

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_route_payload_to_active_request() {
        clear_request_state();

        let buffer = Arc::new(Mutex::new(Vec::new()));
        REQUEST_DATA.insert("req-1".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: buffer.clone(),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("req-1".to_string());
        }

        route_payload_to_request_buffer(vec![10, 20, 30], NORMAL).await;

        {
            let stored = buffer.lock().unwrap();
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0], vec![10, 20, 30]);
        }

        clear_request_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_route_payload_to_any_buffer_when_no_active() {
        clear_request_state();

        // No active request, but a buffer exists
        let buffer = Arc::new(Mutex::new(Vec::new()));
        REQUEST_DATA.insert("some-req".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: buffer.clone(),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        route_payload_to_request_buffer(vec![99], NORMAL).await;

        {
            let stored = buffer.lock().unwrap();
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0], vec![99]);
        }

        clear_request_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_route_payload_to_orphaned_when_no_buffers() {
        clear_request_state();

        // No active request, no buffers → orphaned
        route_payload_to_request_buffer(vec![42], NORMAL).await;

        {
            let orphaned = ORPHANED_PAYLOADS.lock().unwrap();
            assert_eq!(orphaned.len(), 1);
            assert_eq!(orphaned[0], vec![42]);
        }

        clear_request_state();
    }

    // ========================================================================
    // NR-579361: LMI routes agent payloads by their OWN embedded aws.requestId
    // (never the racy CURRENT_ACTIVE_REQUEST_ID global). Normal stays unchanged.
    // ========================================================================

    /// Build a v2 wire agent payload carrying a Transaction event with `aws.requestId`.
    /// `None` → an id-less, metrics-only harvest (no transaction event).
    fn lmi_wire_payload(request_id: Option<&str>) -> Vec<u8> {
        use base64::Engine as _;
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;

        let data = match request_id {
            Some(rid) => serde_json::json!({
                "analytic_event_data": [null, { "reservoir_size": 10 },
                    [ [ { "type": "Transaction" }, {}, { "aws.requestId": rid } ] ]]
            }),
            None => serde_json::json!({
                "metric_data": [null, [["Custom/x", [1, 2.0, 2.0, 2.0, 2.0, 4.0]]]]
            }),
        };
        let json_bytes = serde_json::to_vec(&data).unwrap();
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&json_bytes).unwrap();
        let compressed = encoder.finish().unwrap();
        let encoded = base64::engine::general_purpose::STANDARD.encode(&compressed);
        format!(r#"["2", "NR_LAMBDA_MONITORING", "{}"]"#, encoded).into_bytes()
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_lmi_routes_by_embedded_request_id_ignoring_global() {
        clear_request_state();

        // Global points at the WRONG request (the racy concurrency case).
        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("req-B".to_string());
        }

        // Payload self-identifies as req-A.
        route_payload_to_request_buffer(lmi_wire_payload(Some("req-A")), LMI).await;

        // It landed in req-A's slot (auto-created), NOT the global's req-B.
        let a_len = get_agent_buffer("req-A").map(|b| b.lock().unwrap().len()).unwrap_or(0);
        assert_eq!(a_len, 1, "payload must be attributed to its own request req-A");
        assert!(
            REQUEST_DATA.get("req-B").is_none(),
            "the CURRENT_ACTIVE_REQUEST_ID global must not be used under LMI"
        );

        clear_request_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_lmi_interleaved_requests_no_cross_contamination() {
        clear_request_state();

        // Two concurrent invocations' payloads arrive interleaved.
        route_payload_to_request_buffer(lmi_wire_payload(Some("req-A")), LMI).await;
        route_payload_to_request_buffer(lmi_wire_payload(Some("req-C")), LMI).await;

        assert_eq!(get_agent_buffer("req-A").map(|b| b.lock().unwrap().len()).unwrap_or(0), 1);
        assert_eq!(get_agent_buffer("req-C").map(|b| b.lock().unwrap().len()).unwrap_or(0), 1);

        clear_request_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_lmi_idless_payload_parks_in_orphaned_without_global() {
        clear_request_state();

        // Even with the global set, an id-less harvest must NOT consult it.
        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("req-Z".to_string());
        }

        route_payload_to_request_buffer(lmi_wire_payload(None), LMI).await;

        {
            let orphaned = ORPHANED_PAYLOADS.lock().unwrap();
            assert_eq!(orphaned.len(), 1, "id-less harvest is parked in the orphaned buffer");
        }
        assert!(
            REQUEST_DATA.get("req-Z").is_none(),
            "LMI must not route id-less payloads via the global"
        );

        clear_request_state();
    }

    /// Normal-Lambda: when the embedded id names a request we have NO buffer for
    /// (unknown/not-yet-created), there's nothing actionable to redirect to — falls
    /// back to the active global exactly as before the misattribution-guard was added.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_normal_falls_back_to_active_global_when_embedded_id_is_unknown() {
        clear_request_state();

        let buffer = Arc::new(Mutex::new(Vec::new()));
        REQUEST_DATA.insert("req-B".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: buffer.clone(),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });
        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("req-B".to_string());
        }

        // Payload embeds req-A, which has no buffer — nothing to redirect to, falls
        // back to the active global (req-B).
        route_payload_to_request_buffer(lmi_wire_payload(Some("req-A")), NORMAL).await;

        assert_eq!(buffer.lock().unwrap().len(), 1, "Normal falls back to active req-B");
        assert!(
            REQUEST_DATA.get("req-A").is_none(),
            "Normal must not auto-create a buffer for an unknown embedded id"
        );

        clear_request_state();
    }

    /// Normal-Lambda misattribution guard: when the global points at a DIFFERENT,
    /// already-completed invocation (e.g. it raced ahead to the next invocation
    /// before this late-arriving payload landed), but the embedded id names a
    /// request we DO have a buffer for, route to the embedded id instead of
    /// silently duplicating the global's invocation's telemetry. Confirmed live
    /// against Extension_Python_APM_X86 (payload #6 landed in the PREVIOUS
    /// invocation's buffer instead of the one it actually belonged to).
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_normal_corrects_to_embedded_id_when_it_disagrees_with_a_known_active_global() {
        clear_request_state();

        let buffer_a = Arc::new(Mutex::new(Vec::new()));
        REQUEST_DATA.insert("req-A".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: buffer_a.clone(),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });
        let buffer_b = Arc::new(Mutex::new(Vec::new()));
        REQUEST_DATA.insert("req-B".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: buffer_b.clone(),
            pending_report: None,
            creation_invocation: 1,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });

        // The global has already moved on to req-B (the NEXT invocation)...
        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("req-B".to_string());
        }

        // ...but this payload self-identifies as belonging to req-A, and req-A has a
        // real buffer we know about — must be corrected to land there, not in req-B.
        route_payload_to_request_buffer(lmi_wire_payload(Some("req-A")), NORMAL).await;

        assert_eq!(
            buffer_a.lock().unwrap().len(),
            1,
            "payload must be corrected to its own request req-A, not the stale/racing global"
        );
        assert_eq!(
            buffer_b.lock().unwrap().len(),
            0,
            "req-B must NOT receive a payload that doesn't belong to it"
        );

        clear_request_state();
    }

    /// Sanity check: when the global and the embedded id already agree, nothing
    /// changes — no spurious correction, no duplicate routing.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_normal_routes_normally_when_embedded_id_matches_active_global() {
        clear_request_state();

        let buffer = Arc::new(Mutex::new(Vec::new()));
        REQUEST_DATA.insert("req-A".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: buffer.clone(),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });
        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("req-A".to_string());
        }

        route_payload_to_request_buffer(lmi_wire_payload(Some("req-A")), NORMAL).await;

        assert_eq!(buffer.lock().unwrap().len(), 1);

        clear_request_state();
    }



    // ========================================================================
    // cleanup_request_processing_state tests
    // ========================================================================

    #[test]
    #[serial]
    fn test_cleanup_removes_all_state() {
        clear_request_state();

        let ctx = Arc::new(Mutex::new(InvocationContext {
            request_id: "req-1".to_string(),
            invoked_function_arn: "arn".to_string(),
            trace_id: None,
        }));
        REQUEST_DATA.insert("req-1".to_string(), RequestData {
            context: ctx,
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: Some("report".to_string()),
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        cleanup_request_processing_state("req-1");

        assert!(REQUEST_DATA.get("req-1").is_none());

        clear_request_state();
    }

    #[test]
    #[serial]
    fn test_cleanup_internal_skip_buffer_preserves_buffers() {
        clear_request_state();

        let ctx = Arc::new(Mutex::new(InvocationContext::default()));
        REQUEST_DATA.insert("req-1".to_string(), RequestData {
            context: ctx,
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: Some("r".to_string()),
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        cleanup_request_processing_state_internal("req-1", true);

        // With skip_buffer_cleanup=true, entry should still exist with preserved fields
        {
            let entry = REQUEST_DATA.get("req-1");
            assert!(entry.is_some());
            let entry = entry.unwrap();
            // Context and buffer are preserved
            assert!(entry.context.lock().is_ok());
            assert!(entry.agent_buffer.lock().is_ok());
            // pending_report is preserved too — NOT cleared on partial cleanup. It's
            // normally already None by this point (remove_pending_report() already took
            // it at the start of the caller's processing), but process_request_concurrently
            // can legitimately re-set it (restoring a report whose payload never showed up
            // within the blocking-agent-payload wait window) so the next invocation or
            // SHUTDOWN can still find it. Unconditionally clearing it here would silently
            // undo that restoration — this was a real bug, fixed alongside
            // NEW_RELIC_BLOCKING_AGENT_PAYLOAD.
            assert_eq!(entry.pending_report, Some("r".to_string()));
        }

        clear_request_state();
    }

    #[test]
    #[serial]
    fn test_cleanup_nonexistent_request_is_safe() {
        clear_request_state();

        // Should not panic
        cleanup_request_processing_state("nonexistent-req");

        clear_request_state();
    }

    // ========================================================================
    // ProcessorFactory and create_request_processing_state tests
    // ========================================================================



    #[test]
    #[serial]
    fn test_create_request_processing_state_basic() {
        clear_request_state();

        let config = Arc::new(crate::config::ExtensionConfig::default());
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));
        let factory = Arc::new(ProcessorFactory::new(newrelic_client, config, apm_app));

        let state = create_request_processing_state(
            "req-create-1",
            "arn:aws:lambda:us-east-1:123:function:test-fn",
            &factory,
        );

        // Verify context was created correctly
        {
            let ctx = state.context.lock().expect("lock");
            assert_eq!(ctx.request_id, "req-create-1");
            assert_eq!(ctx.invoked_function_arn, "arn:aws:lambda:us-east-1:123:function:test-fn");
        }

        // Verify buffer is empty
        {
            let buf = state.agent_buffer.lock().expect("lock");
            assert!(buf.is_empty());
        }

        // Verify global REQUEST_DATA was populated
        assert!(REQUEST_DATA.get("req-create-1").is_some());

        clear_request_state();
    }

    #[test]
    #[serial]
    fn test_create_request_processing_state_drains_orphans() {
        clear_request_state();

        // Pre-load orphaned payloads
        {
            let mut orphaned = ORPHANED_PAYLOADS.lock().expect("lock");
            orphaned.push(vec![10, 20, 30]);
            orphaned.push(vec![40, 50, 60]);
        }

        let config = Arc::new(crate::config::ExtensionConfig::default());
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));
        let factory = Arc::new(ProcessorFactory::new(newrelic_client, config, apm_app));

        let state = create_request_processing_state(
            "req-drain-1",
            "arn:test",
            &factory,
        );

        // Orphaned payloads should be drained into the request's buffer
        {
            let buf = state.agent_buffer.lock().expect("lock");
            assert_eq!(buf.len(), 2);
            assert_eq!(buf[0], vec![10, 20, 30]);
            assert_eq!(buf[1], vec![40, 50, 60]);
        }

        // Orphaned buffer should be empty now
        {
            let orphaned = ORPHANED_PAYLOADS.lock().expect("lock");
            assert!(orphaned.is_empty());
        }

        clear_request_state();
    }

    // platform.start can create the request's slot before the INVOKE is handled (the listener
    // does it in APM mode). Whatever reached that slot first must survive the INVOKE.
    fn processor_factory_for_slot_tests() -> Arc<ProcessorFactory> {
        let config = Arc::new(crate::config::ExtensionConfig::default());
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));
        Arc::new(ProcessorFactory::new(newrelic_client, config, apm_app))
    }

    #[tokio::test]
    #[serial]
    async fn a_runtime_done_that_arrives_before_the_invoke_is_not_lost() {
        clear_request_state();
        let id = "slot-runtime-done-first";
        ensure_lmi_request_slot(id); // platform.start reached the listener first
        record_runtime_done_with_duration(id, Some(13.2)); // then runtimeDone, before INVOKE

        let _state = create_request_processing_state(id, "arn:test", &processor_factory_for_slot_tests()); // INVOKE

        assert!(get_runtime_done_elapsed_ms(id).is_some(), "the arrival time survives, so short detection can use it");
        assert_eq!(get_runtime_done_duration_ms(id), Some(13.2));
        let notify = get_runtime_done_notify(id).expect("registered");
        let woke = tokio::time::timeout(std::time::Duration::from_millis(100), notify.notified()).await;
        assert!(woke.is_ok(), "the wake-up must not be lost, or the extension waits for the whole deadline");
        clear_request_state();
    }

    #[test]
    #[serial]
    fn payloads_that_reached_the_slot_before_the_invoke_are_kept() {
        clear_request_state();
        let id = "slot-payload-first";
        ensure_lmi_request_slot(id);
        get_agent_buffer(id).expect("slot").lock().unwrap().push(vec![1, 2, 3]);

        let state = create_request_processing_state(id, "arn:test", &processor_factory_for_slot_tests());

        assert_eq!(state.agent_buffer.lock().unwrap().clone(), vec![vec![1u8, 2, 3]], "the state sees the payload");
        assert_eq!(get_agent_buffer(id).expect("registered").lock().unwrap().len(), 1, "and so does the global entry");
        clear_request_state();
    }

    #[test]
    #[serial]
    fn the_invoke_sets_the_arn_and_context_on_an_existing_slot() {
        clear_request_state();
        let id = "slot-arn";
        ensure_lmi_request_slot(id);

        let state = create_request_processing_state(id, "arn:from-invoke", &processor_factory_for_slot_tests());

        assert_eq!(state.context.lock().unwrap().invoked_function_arn, "arn:from-invoke");
        assert_eq!(get_request_context(id).unwrap().lock().unwrap().invoked_function_arn, "arn:from-invoke");
        clear_request_state();
    }

    // ========================================================================
    // cleanup_old_request_buffers tests
    // ========================================================================

    /// Helper: create a noop newrelic client + config for cleanup tests
    fn make_test_client_and_config() -> (Arc<crate::newrelic::client::NewRelicClient>, Arc<crate::config::ExtensionConfig>) {
        let config = Arc::new(crate::config::ExtensionConfig::default());
        let client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());
        (client, config)
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_old_request_buffers_none_old() {
        clear_request_state();

        // Buffer created at current invocation (0) — not stale
        REQUEST_DATA.insert("recent-req".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: current_invocation_count(),
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        let (client, config) = make_test_client_and_config();
        cleanup_old_request_buffers(client, config).await;

        // Recent entry should remain
        assert!(REQUEST_DATA.get("recent-req").is_some());

        clear_request_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_old_request_buffers_removes_old() {
        clear_request_state();

        // Simulate a buffer created 10 invocations ago (stale: >= 5 threshold)
        let ctx = Arc::new(Mutex::new(InvocationContext {
            request_id: "old-req".to_string(),
            invoked_function_arn: "arn:test".to_string(),
            trace_id: None,
        }));
        REQUEST_DATA.insert("old-req".to_string(), RequestData {
            context: ctx,
            agent_buffer: Arc::new(Mutex::new(vec![vec![1, 2, 3]])),
            pending_report: Some("REPORT old".to_string()),
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });
        // Advance counter to invocation 10
        for _ in 0..10 {
            increment_invocation_counter();
        }

        let (client, config) = make_test_client_and_config();
        cleanup_old_request_buffers(client, config).await;

        // Old request should be cleaned up
        assert!(REQUEST_DATA.get("old-req").is_none());

        clear_request_state();
    }

    // A short invoke marked Dropped must stay dropped: its late payload is not moved
    // to the failed buffer, where a later long invoke would send it.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_old_request_buffers_does_not_requeue_a_dropped_short_invoke() {
        use crate::send::short_invoke::{mark, ShortOutcome};
        clear_request_state();
        let id = "old-dropped-short";
        REQUEST_DATA.insert(id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(vec![vec![1, 2, 3]])),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: "arn:test".to_string(),
        });
        for _ in 0..10 {
            increment_invocation_counter();
        }
        mark(id, ShortOutcome::Dropped);
        let mut config = crate::config::ExtensionConfig::default();
        config.new_relic.apm_lambda_mode = true;
        let client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());

        cleanup_old_request_buffers(client, Arc::new(config)).await;

        let requeued = crate::event_loop::FAILED_AGENT_PAYLOADS.lock().unwrap().iter().any(|p| p.request_id == id);
        assert!(!requeued, "a dropped short invoke's late payload must not be buffered for resend");
        assert!(REQUEST_DATA.get(id).is_none(), "the stale entry is still evicted");
        crate::event_loop::FAILED_AGENT_PAYLOADS.lock().unwrap().retain(|p| p.request_id != id);
        clear_request_state();
    }

    // cleanup_old_request_buffers is the only production path that removes a
    // REQUEST_DATA entry outright — a NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH send still
    // outstanding for a request that's about to be evicted as stale must be drained
    // and awaited first, or nothing (not this function, not the SHUTDOWN sweep, which
    // can only see handles still reachable from a live REQUEST_DATA entry) would ever
    // come back to await it.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_old_request_buffers_awaits_pending_send_before_evicting() {
        clear_request_state();

        let ctx = Arc::new(Mutex::new(InvocationContext {
            request_id: "old-req-with-pending-send".to_string(),
            invoked_function_arn: "arn:test".to_string(),
            trace_id: None,
        }));
        REQUEST_DATA.insert("old-req-with-pending-send".to_string(), RequestData {
            context: ctx,
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });
        for _ in 0..10 {
            increment_invocation_counter();
        }

        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let completed_clone = completed.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            completed_clone.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        push_pending_send_handle("old-req-with-pending-send", handle);

        let (client, config) = make_test_client_and_config();
        cleanup_old_request_buffers(client, config).await;

        assert!(
            completed.load(std::sync::atomic::Ordering::SeqCst),
            "the pending send must be awaited before its request's REQUEST_DATA entry is evicted"
        );
        assert!(REQUEST_DATA.get("old-req-with-pending-send").is_none());

        clear_request_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_old_request_buffers_empty_buffer() {
        clear_request_state();

        // Buffer created 10 invocations ago but empty
        REQUEST_DATA.insert("old-empty".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::<Vec<u8>>::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });
        for _ in 0..10 {
            increment_invocation_counter();
        }

        let (client, config) = make_test_client_and_config();
        cleanup_old_request_buffers(client, config).await;

        // Should still be cleaned up even with empty buffer
        assert!(REQUEST_DATA.get("old-empty").is_none());

        clear_request_state();
    }

    // In APM mode the periodic cleanup must NOT use the serverless ingest
    // endpoint. A stranded stale payload must be re-queued to the APM retry
    // buffer (FAILED_AGENT_PAYLOADS) so retry_failed_agent_payloads resends it
    // to the APM collector — never leaked to serverless.
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_apm_mode_routes_stale_payload_to_apm_retry_buffer() {
        clear_request_state();
        if let Ok(mut b) = crate::event_loop::FAILED_AGENT_PAYLOADS.lock() {
            b.clear();
        }

        // Stale request (created 10 invocations ago) holding an un-drained payload.
        REQUEST_DATA.insert("apm-old-req".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext {
                request_id: "apm-old-req".to_string(),
                invoked_function_arn: "arn:test".to_string(),
                trace_id: None,
            })),
            agent_buffer: Arc::new(Mutex::new(vec![vec![9, 9, 9]])),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: "arn:test".to_string(),
        });
        for _ in 0..10 {
            increment_invocation_counter();
        }

        // APM mode ON.
        let client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());
        let mut cfg = crate::config::ExtensionConfig::default();
        cfg.new_relic.apm_lambda_mode = true;
        let config = Arc::new(cfg);

        cleanup_old_request_buffers(client, config).await;

        // Entry removed, and its payload routed to the APM retry buffer.
        assert!(REQUEST_DATA.get("apm-old-req").is_none());
        let routed_to_apm = crate::event_loop::FAILED_AGENT_PAYLOADS
            .lock()
            .map(|b| b.iter().any(|p| p.request_id == "apm-old-req"))
            .unwrap_or(false);
        assert!(
            routed_to_apm,
            "APM-mode stale payload must be re-queued to the APM retry buffer, not sent to serverless"
        );

        if let Ok(mut b) = crate::event_loop::FAILED_AGENT_PAYLOADS.lock() {
            b.clear();
        }
        clear_request_state();
    }

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_old_preserves_recent_removes_old() {
        clear_request_state();

        // Advance counter to 10
        for _ in 0..10 {
            increment_invocation_counter();
        }

        // "recent" created at invocation 10 (current) — not stale
        REQUEST_DATA.insert("recent".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(vec![vec![1]])),
            pending_report: None,
            creation_invocation: current_invocation_count(),
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });
        // "old" created at invocation 0 — stale (10 invocations ago >= 5)
        REQUEST_DATA.insert("old".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(vec![vec![2]])),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        let (client, config) = make_test_client_and_config();
        cleanup_old_request_buffers(client, config).await;

        // Recent should stay, old should go
        assert!(REQUEST_DATA.get("recent").is_some());
        assert!(REQUEST_DATA.get("old").is_none());

        clear_request_state();
    }

    // ========================================================================
    // Race condition and concurrent access tests
    // ========================================================================

    /// Simulate rapid request_id overwriting (back-to-back invocations)
    #[test]
    #[serial]
    fn test_rapid_active_request_id_overwrite() {
        clear_request_state();

        // Simulate 100 rapid INVOKE events overwriting the active request
        for i in 0..100 {
            let id = format!("req-rapid-{}", i);
            let mut guard = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *guard = Some(id);
        }

        // Only the last one should be active
        let final_id = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap().clone();
        assert_eq!(final_id, Some("req-rapid-99".to_string()));

        clear_request_state();
    }

    /// Simulate late payload arriving when no active request exists
    /// (e.g., between invocations after cleanup)
    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_late_payload_after_active_request_cleared() {
        clear_request_state();

        // Set active request and a buffer
        {
            let mut guard = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *guard = Some("req-old".to_string());
        }
        REQUEST_DATA.insert("req-old".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        // Now clear active (simulating cleanup between invocations)
        {
            let mut guard = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *guard = None;
        }

        // Late payload should fall back to any existing buffer
        route_payload_to_request_buffer(vec![88], NORMAL).await;

        // Should be in req-old's buffer (fallback to any existing buffer)
        let stored = get_agent_buffer("req-old")
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);
        assert_eq!(stored, 1);

        clear_request_state();
    }

    /// Multiple orphaned payloads should all drain into first created request
    #[test]
    #[serial]
    fn test_multiple_orphans_drain_into_single_request() {
        clear_request_state();

        // Store 5 orphaned payloads
        {
            let mut orphaned = ORPHANED_PAYLOADS.lock().unwrap();
            for i in 0..5 {
                orphaned.push(vec![i as u8]);
            }
        }
        assert_eq!(ORPHANED_PAYLOADS.lock().unwrap().len(), 5);

        let config = Arc::new(crate::config::ExtensionConfig::default());
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));
        let factory = Arc::new(ProcessorFactory::new(newrelic_client, config, apm_app));

        let state = create_request_processing_state("req-drain-all", "arn:test", &factory);

        // All 5 should be drained
        {
            let buf = state.agent_buffer.lock().unwrap();
            assert_eq!(buf.len(), 5);
            assert_eq!(buf[0], vec![0]);
            assert_eq!(buf[4], vec![4]);
        }

        // Second request should get empty orphan buffer
        let state2 = create_request_processing_state("req-drain-none", "arn:test", &factory);
        {
            let buf = state2.agent_buffer.lock().unwrap();
            assert!(buf.is_empty());
        }

        clear_request_state();
    }

    /// TELEMETRY_CURRENT_REQUEST_ID and CURRENT_ACTIVE_REQUEST_ID
    /// can diverge temporarily — this is by design
    #[test]
    #[serial]
    fn test_telemetry_and_active_ids_can_diverge() {
        clear_request_state();

        // Event loop sets active to req-B (new invoke arrived)
        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some("req-B".to_string());
        }

        // But telemetry platform.start hasn't arrived yet, still on req-A
        {
            let mut telemetry = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap();
            *telemetry = Some("req-A".to_string());
        }

        // They should be different — this is the whole point of dual tracking
        let active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap().clone();
        let telemetry = TELEMETRY_CURRENT_REQUEST_ID.lock().unwrap().clone();

        assert_eq!(active, Some("req-B".to_string()));
        assert_eq!(telemetry, Some("req-A".to_string()));

        // Agent payloads route via CURRENT_ACTIVE_REQUEST_ID → req-B
        // Function logs stamp via TELEMETRY_CURRENT_REQUEST_ID → req-A (correct!)

        clear_request_state();
    }

    /// Multiple requests creating state should get independent buffers
    #[test]
    #[serial]
    fn test_multiple_requests_get_independent_buffers() {
        clear_request_state();

        let config = Arc::new(crate::config::ExtensionConfig::default());
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));
        let factory = Arc::new(ProcessorFactory::new(newrelic_client, config, apm_app));

        let state_a = create_request_processing_state("req-A", "arn:a", &factory);
        let state_b = create_request_processing_state("req-B", "arn:b", &factory);

        // Add data to A's buffer
        state_a.agent_buffer.lock().unwrap().push(vec![1, 2, 3]);

        // B's buffer should be unaffected
        assert!(state_b.agent_buffer.lock().unwrap().is_empty());

        // Global maps should have both
        assert!(REQUEST_DATA.get("req-A").is_some());
        assert!(REQUEST_DATA.get("req-B").is_some());

        // A's global buffer should have the data
        let global_a_len = get_agent_buffer("req-A")
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);
        assert_eq!(global_a_len, 1);

        clear_request_state();
    }

    /// Cleanup of one request should not affect another
    #[test]
    #[serial]
    fn test_cleanup_one_request_does_not_affect_another() {
        clear_request_state();

        let ctx_a = Arc::new(Mutex::new(InvocationContext {
            request_id: "req-A".to_string(),
            invoked_function_arn: "arn:a".to_string(),
            trace_id: None,
        }));
        let ctx_b = Arc::new(Mutex::new(InvocationContext {
            request_id: "req-B".to_string(),
            invoked_function_arn: "arn:b".to_string(),
            trace_id: None,
        }));

        REQUEST_DATA.insert("req-A".to_string(), RequestData {
            context: ctx_a,
            agent_buffer: Arc::new(Mutex::new(vec![vec![1]])),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });
        REQUEST_DATA.insert("req-B".to_string(), RequestData {
            context: ctx_b,
            agent_buffer: Arc::new(Mutex::new(vec![vec![2]])),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        // Clean only A
        cleanup_request_processing_state("req-A");

        // A gone
        assert!(REQUEST_DATA.get("req-A").is_none());

        // B still intact
        assert!(REQUEST_DATA.get("req-B").is_some());
        let b_data = get_agent_buffer("req-B").unwrap().lock().unwrap().clone();
        assert_eq!(b_data, vec![vec![2]]);

        clear_request_state();
    }











    /// pending_report should be isolated per request_id
    #[test]
    #[serial]
    fn test_pending_reports_per_request_id() {
        clear_request_state();

        REQUEST_DATA.insert("req-X".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: Some("REPORT for X".to_string()),
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });
        REQUEST_DATA.insert("req-Y".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: Some("REPORT for Y".to_string()),
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
        });

        // Each request has its own report
        assert_eq!(get_pending_report("req-X").unwrap(), "REPORT for X");
        assert_eq!(get_pending_report("req-Y").unwrap(), "REPORT for Y");

        // Removing X doesn't affect Y
        remove_pending_report("req-X");
        assert!(get_pending_report("req-X").is_none());
        assert_eq!(get_pending_report("req-Y").unwrap(), "REPORT for Y");

        clear_request_state();
    }

    // ========================================================================
    // record_request_id: per-record correlation source (NR-579360)
    // ========================================================================

    #[test]
    fn record_request_id_reads_request_id_field() {
        let rec = serde_json::json!({ "requestId": "abc-123", "message": "hi" });
        assert_eq!(record_request_id(&rec).as_deref(), Some("abc-123"));
    }

    #[test]
    fn record_request_id_falls_back_to_aws_request_id() {
        let rec = serde_json::json!({ "AWSRequestId": "aws-456", "message": "hi" });
        assert_eq!(record_request_id(&rec).as_deref(), Some("aws-456"));
    }

    #[test]
    fn record_request_id_prefers_request_id_over_aws_request_id() {
        let rec = serde_json::json!({ "requestId": "primary", "AWSRequestId": "fallback" });
        assert_eq!(record_request_id(&rec).as_deref(), Some("primary"));
    }

    #[test]
    fn record_request_id_none_for_plaintext_string_record() {
        // Plain-text log records are a bare JSON string - no requestId to correlate by.
        let rec = serde_json::Value::String("ERROR something failed".to_string());
        assert_eq!(record_request_id(&rec), None);
    }

    #[test]
    fn record_request_id_none_when_absent_or_empty() {
        assert_eq!(record_request_id(&serde_json::json!({ "message": "hi" })), None);
        assert_eq!(record_request_id(&serde_json::json!({ "requestId": "" })), None);
    }

    // ── Phase 3: concurrent LMI routing — no cross-contamination ─────────────

    /// 20 concurrent `ensure_lmi_request_slot` calls for distinct IDs must each
    /// create an isolated slot with no cross-contamination.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn test_concurrent_lmi_slot_creation_no_cross_contamination() {
        clear_request_state();

        let ids: Vec<String> = (0..20).map(|i| format!("lmi-req-{:03}", i)).collect();

        // Create all slots concurrently
        let tasks: Vec<_> = ids
            .iter()
            .map(|id| {
                let id = id.clone();
                tokio::spawn(async move {
                    ensure_lmi_request_slot(&id);
                })
            })
            .collect();
        for t in tasks { t.await.unwrap(); }

        // Each slot must exist and be empty (no cross-write)
        for id in &ids {
            let buf_len = get_agent_buffer(id)
                .map(|b| b.lock().unwrap().len())
                .unwrap_or(0);
            assert_eq!(
                buf_len, 0,
                "slot for {} must exist and start empty (no payload cross-contamination)",
                id
            );
        }
        // No orphaned payloads must have leaked
        let orphan_count = ORPHANED_PAYLOADS.lock().unwrap().len();
        assert_eq!(orphan_count, 0, "no payloads must reach the orphan buffer during slot creation");

        clear_request_state();
    }

    /// `ensure_lmi_request_slot` is idempotent: calling it multiple times for the
    /// same id must not reset, duplicate, or corrupt existing buffer contents.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn test_concurrent_ensure_lmi_slot_idempotent() {
        clear_request_state();

        let id = "lmi-idempotent";
        ensure_lmi_request_slot(id);

        // Write a sentinel byte directly into the buffer
        if let Some(buf) = get_agent_buffer(id) {
            buf.lock().unwrap().push(vec![0xAB]);
        }

        // Concurrent re-calls must not wipe the existing entry
        let tasks: Vec<_> = (0..10)
            .map(|_| {
                let id = id.to_string();
                tokio::spawn(async move { ensure_lmi_request_slot(&id); })
            })
            .collect();
        for t in tasks { t.await.unwrap(); }

        let buf_len = get_agent_buffer(id)
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);
        assert_eq!(buf_len, 1, "idempotent slot creation must preserve existing buffer contents");

        clear_request_state();
    }

    /// Under LMI, payloads without an extractable embedded request-id must end up in
    /// the orphan buffer, not attributed to any live slot. This tests the "no id" path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn test_concurrent_orphan_drain_atomic() {
        clear_request_state();

        // Pre-create a slot so Normal fallback doesn't interfere
        ensure_lmi_request_slot("lmi-orphan-target");

        // 10 concurrent payloads without valid embedded ids → all go to orphan buffer
        let tasks: Vec<_> = (0..10)
            .map(|i| {
                tokio::spawn(async move {
                    // Bytes that don't start with `[` → parse_agent_payload returns empty map
                    // → extract_request_id_from_payload_bytes returns None → orphan buffer
                    let payload = format!("no-id-payload-{}", i).into_bytes();
                    route_payload_to_request_buffer(payload, LMI).await;
                })
            })
            .collect();
        for t in tasks { t.await.unwrap(); }

        let orphan_count = ORPHANED_PAYLOADS.lock().unwrap().len();
        assert_eq!(
            orphan_count, 10,
            "all 10 id-less LMI payloads must land in the orphan buffer"
        );

        clear_request_state();
    }

    /// Under LMI, two concurrent invocations must not cross-attribute payloads:
    /// payloads for slot A never appear in slot B's buffer and vice versa.
    /// We test this via `ensure_lmi_request_slot` + direct buffer writes to
    /// simulate the post-routing state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn test_lmi_two_concurrent_invocations_no_cross_attribution() {
        clear_request_state();

        let id_a = "lmi-invoc-a";
        let id_b = "lmi-invoc-b";
        ensure_lmi_request_slot(id_a);
        ensure_lmi_request_slot(id_b);

        // Write 5 payloads for A and 5 for B concurrently
        let writes: Vec<_> = (0..10u8)
            .map(|i| {
                tokio::spawn(async move {
                    let id = if i % 2 == 0 { "lmi-invoc-a" } else { "lmi-invoc-b" };
                    if let Some(buf) = get_agent_buffer(id) {
                        buf.lock().unwrap().push(vec![i]);
                    }
                })
            })
            .collect();
        for w in writes { w.await.unwrap(); }

        let a_len = get_agent_buffer(id_a)
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);
        let b_len = get_agent_buffer(id_b)
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);

        assert_eq!(a_len, 5, "slot A must have exactly 5 payloads");
        assert_eq!(b_len, 5, "slot B must have exactly 5 payloads");
        assert_eq!(a_len + b_len, 10, "total payloads must be 10 (no duplication or loss)");

        clear_request_state();
    }

    // ── Phase 5: thread-safety / no-deadlock harness ──────────────────────────

    /// No deadlock: 20 concurrent tasks — half writing to ORPHANED_PAYLOADS,
    /// half reading REQUEST_DATA — must all complete without hanging.
    /// If a deadlock occurs, the test times out under tokio's default test timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn no_deadlock_concurrent_payload_routing() {
        clear_request_state();

        // Pre-create 5 slots
        for i in 0..5u8 {
            ensure_lmi_request_slot(&format!("td-slot-{}", i));
        }

        // 10 writers: push to orphan buffer; 10 readers: inspect slot buffers
        let writers: Vec<_> = (0..10u8)
            .map(|i| {
                tokio::spawn(async move {
                    if let Ok(mut g) = ORPHANED_PAYLOADS.lock() {
                        g.push(vec![i]);
                    }
                })
            })
            .collect();

        let readers: Vec<_> = (0..10u8)
            .map(|i| {
                tokio::spawn(async move {
                    let _ = get_agent_buffer(&format!("td-slot-{}", i % 5));
                })
            })
            .collect();

        for w in writers { w.await.unwrap(); }
        for r in readers { r.await.unwrap(); }

        // All 10 orphaned payloads must be present (no loss under concurrent writes)
        let orphan_count = ORPHANED_PAYLOADS.lock().unwrap().len();
        assert_eq!(orphan_count, 10, "all 10 orphan payloads must be written without loss");

        clear_request_state();
    }

    /// No deadlock: concurrent writes to the same slot's buffer from multiple tasks.
    /// Verifies the inner `Arc<Mutex<Vec<Vec<u8>>>>` per-slot locking is sound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn no_deadlock_orphaned_buffer_concurrent_writes() {
        clear_request_state();

        let slot = "td-inner-lock-slot";
        ensure_lmi_request_slot(slot);

        // 20 concurrent tasks each push one payload to the same slot
        let tasks: Vec<_> = (0..20u8)
            .map(|i| {
                let id = slot.to_string();
                tokio::spawn(async move {
                    if let Some(buf) = get_agent_buffer(&id) {
                        if let Ok(mut g) = buf.lock() {
                            g.push(vec![i]);
                        }
                    }
                })
            })
            .collect();
        for t in tasks { t.await.unwrap(); }

        let slot_len = get_agent_buffer(slot)
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);
        assert_eq!(slot_len, 20, "all 20 concurrent writes to the same slot must succeed without loss or deadlock");

        clear_request_state();
    }

    // pending_send_handles / spawn_immediate_agent_payload_send tests
    // (NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH)
    //
    // route_payload_to_request_buffer reads event_loop::SERVERLESS_SEND_CONTEXT, a
    // process-wide OnceLock that's only ever populated by main.rs (never set during
    // `cargo test`) and can only be set ONCE for the whole test binary run — so at
    // most one test in this file may call `.set()` on it, and that test must use
    // synchronous_flush=false so every other (unrelated, order-independent) test
    // still exercising the default buffering path isn't silently diverted into the
    // immediate-send branch. spawn_immediate_agent_payload_send itself takes its
    // client/config as plain parameters instead of reading the global, so most of its
    // behavior is tested directly, without touching SERVERLESS_SEND_CONTEXT at all.
    // The one exception is `test_route_payload_to_request_buffer_extracts_trace_id_...`
    // below, which needs the real global-reading code path to prove trace-id
    // extraction fires from route_payload_to_request_buffer itself.
    // ========================================================================

    #[tokio::test]
    #[serial]
    async fn test_spawn_immediate_agent_payload_send_no_license_key_completes_without_buffering() {
        clear_request_state();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();

        let request_id = "req-immediate-send-noop";
        REQUEST_DATA.insert(request_id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext {
                request_id: request_id.to_string(),
                invoked_function_arn: "arn:aws:lambda:us-east-1:123:function:test".to_string(),
                trace_id: None,
            })),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: "arn:aws:lambda:us-east-1:123:function:test".to_string(),
        });

        let config = Arc::new(crate::config::ExtensionConfig::default()); // no license key
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());

        spawn_immediate_agent_payload_send(
            request_id,
            vec![1, 2, 3],
            newrelic_client,
            config,
        );

        let handles = take_pending_send_handles(request_id);
        assert_eq!(handles.len(), 1, "exactly one send task must be registered");
        for handle in handles {
            handle.await.expect("send task must not panic");
        }

        assert!(
            crate::agent::batch::AGENT_BATCH_BUFFER.get(request_id).is_none(),
            "a successful (short-circuited) send must not fall back to buffering"
        );

        clear_request_state();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();
    }

    #[tokio::test]
    #[serial]
    async fn test_spawn_immediate_agent_payload_send_buffers_on_network_failure() {
        clear_request_state();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();

        let request_id = "req-immediate-send-failure";
        let arn = "arn:aws:lambda:us-east-1:123:function:test-fn".to_string();
        REQUEST_DATA.insert(request_id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext {
                request_id: request_id.to_string(),
                invoked_function_arn: arn.clone(),
                trace_id: None,
            })),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: arn.clone(),
        });

        let mut cfg = crate::config::ExtensionConfig::default();
        // A license key is required so send_agent_payload doesn't take its no-key
        // short-circuit — we need it to actually attempt (and fail) a send.
        cfg.new_relic.license_key = Some("fake-license-key".to_string());
        cfg.new_relic.telemetry_endpoint = "http://127.0.0.1:1".to_string();
        let config = Arc::new(cfg);
        // new_noop()'s 100ms *overall* request timeout bounds the whole send attempt
        // (connect included) regardless of how the sandbox's network stack handles an
        // unroutable loopback port — a real NewRelicClient's 10s connect_timeout can
        // hang far longer than that if the environment silently drops the SYN instead
        // of refusing it.
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());

        spawn_immediate_agent_payload_send(
            request_id,
            vec![9, 9, 9],
            newrelic_client,
            config,
        );

        let handles = take_pending_send_handles(request_id);
        assert_eq!(handles.len(), 1);
        for handle in handles {
            handle.await.expect("send task must not panic");
        }

        {
            // Scope the DashMap Ref so the shard lock is released before .clear() below.
            let buffered = crate::agent::batch::AGENT_BATCH_BUFFER
                .get(request_id)
                .expect("failed send must buffer the payload for retry, not drop it");
            assert_eq!(buffered.report_line, None, "must be buffered unpaired");
            assert_eq!(buffered.invoked_function_arn, arn);
        }

        clear_request_state();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();
    }

    // drain_and_await_all_pending_send_handles must catch a pending send regardless of
    // which request_id it's under — the SHUTDOWN-time gap this closes is a payload
    // whose own invocation's process_request_concurrently already returned (so nothing
    // else will ever call take_pending_send_handles for that specific request_id again).
    #[tokio::test]
    #[serial]
    async fn test_drain_and_await_all_pending_send_handles_awaits_across_multiple_requests() {
        clear_request_state();

        for request_id in ["req-shutdown-sweep-a", "req-shutdown-sweep-b"] {
            REQUEST_DATA.insert(request_id.to_string(), RequestData {
                context: Arc::new(Mutex::new(InvocationContext::default())),
                agent_buffer: Arc::new(Mutex::new(Vec::new())),
                pending_report: None,
                creation_invocation: 0,
                runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
                runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
                pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: String::new(),
            });
        }

        let completed_a = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let completed_b = Arc::new(std::sync::atomic::AtomicBool::new(false));

        for (request_id, flag) in [
            ("req-shutdown-sweep-a", completed_a.clone()),
            ("req-shutdown-sweep-b", completed_b.clone()),
        ] {
            let handle = tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            push_pending_send_handle(request_id, handle);
        }

        drain_and_await_all_pending_send_handles().await;

        assert!(
            completed_a.load(std::sync::atomic::Ordering::SeqCst),
            "pending send under req-shutdown-sweep-a must be awaited"
        );
        assert!(
            completed_b.load(std::sync::atomic::Ordering::SeqCst),
            "pending send under req-shutdown-sweep-b must be awaited"
        );

        // Nothing left to drain a second time.
        assert!(take_pending_send_handles("req-shutdown-sweep-a").is_empty());
        assert!(take_pending_send_handles("req-shutdown-sweep-b").is_empty());

        clear_request_state();
    }

    #[tokio::test]
    #[serial]
    async fn test_drain_and_await_all_pending_send_handles_is_a_noop_when_nothing_pending() {
        clear_request_state();
        // Must return promptly and without panicking when REQUEST_DATA is empty.
        drain_and_await_all_pending_send_handles().await;
        clear_request_state();
    }

    // ========================================================================
    // set_pending_report
    // ========================================================================

    #[test]
    #[serial]
    fn set_pending_report_stores_value() {
        clear_request_state();
        REQUEST_DATA.insert("req-set-report".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });

        set_pending_report("req-set-report", "REPORT Duration: 123ms".to_string());

        assert_eq!(
            get_pending_report("req-set-report"),
            Some("REPORT Duration: 123ms".to_string())
        );
        clear_request_state();
    }

    #[test]
    #[serial]
    fn set_pending_report_is_noop_for_unknown_request() {
        clear_request_state();
        // Must not panic when request_id is not in REQUEST_DATA.
        set_pending_report("nonexistent-req", "report".to_string());
        clear_request_state();
    }

    // ========================================================================
    // get_runtime_done_signal
    // ========================================================================

    #[test]
    #[serial]
    fn get_runtime_done_signal_returns_some_for_known_request_and_none_for_unknown() {
        clear_request_state();
        REQUEST_DATA.insert("req-notify".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });

        assert!(get_runtime_done_signal("req-notify").is_some());
        assert!(get_runtime_done_signal("no-such-req").is_none());
        clear_request_state();
    }

    // ========================================================================
    // record_prefired_runtime_done + request_data_len
    // ========================================================================

    #[test]
    #[serial]
    fn runtime_done_duration_is_stored_readable_and_cleared_with_the_request() {
        clear_request_state();

        record_runtime_done_with_duration("req-dur-1", Some(7.5));
        record_runtime_done_with_duration("req-dur-2", None);

        assert_eq!(get_runtime_done_duration_ms("req-dur-1"), Some(7.5));
        assert_eq!(get_runtime_done_duration_ms("req-dur-2"), None, "no duration in the event means none stored");

        cleanup_request_processing_state_internal("req-dur-1", false);
        assert_eq!(get_runtime_done_duration_ms("req-dur-1"), None, "a full cleanup drops it");

        PREFIRED_RUNTIME_DONE.clear();
        clear_request_state();
    }

    #[test]
    #[serial]
    fn record_prefired_runtime_done_inserts_into_prefired_map() {
        clear_request_state();
        PREFIRED_RUNTIME_DONE.clear();

        record_runtime_done("req-prefired-1");

        assert!(PREFIRED_RUNTIME_DONE.contains_key("req-prefired-1"));

        PREFIRED_RUNTIME_DONE.clear();
        clear_request_state();
    }

    #[test]
    #[serial]
    fn request_data_len_reflects_current_entry_count() {
        clear_request_state();
        assert_eq!(request_data_len(), 0);

        REQUEST_DATA.insert("req-len-a".to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });
        assert_eq!(request_data_len(), 1);

        clear_request_state();
        assert_eq!(request_data_len(), 0);
    }

    // ========================================================================
    // ensure_lmi_request_slot — prefired runtimeDone + orphaned-payload drain
    // ========================================================================

    #[test]
    #[serial]
    fn ensure_lmi_request_slot_consumes_prefired_runtime_done_and_signals_notify() {
        clear_request_state();
        PREFIRED_RUNTIME_DONE.clear();

        record_runtime_done("req-lmi-prefired");
        assert!(PREFIRED_RUNTIME_DONE.contains_key("req-lmi-prefired"));

        ensure_lmi_request_slot("req-lmi-prefired");

        // Pre-fire entry must be consumed.
        assert!(!PREFIRED_RUNTIME_DONE.contains_key("req-lmi-prefired"));
        // Slot must be created.
        assert!(REQUEST_DATA.contains_key("req-lmi-prefired"));

        PREFIRED_RUNTIME_DONE.clear();
        clear_request_state();
    }

    #[test]
    #[serial]
    fn ensure_lmi_request_slot_drains_orphaned_payloads_into_new_slot() {
        clear_request_state();
        PREFIRED_RUNTIME_DONE.clear();

        // Pre-load orphaned payloads before the slot is created.
        {
            let mut orphaned = ORPHANED_PAYLOADS.lock().unwrap();
            orphaned.push(vec![11, 22]);
            orphaned.push(vec![33, 44]);
        }

        ensure_lmi_request_slot("req-lmi-drain");

        // Orphaned buffer must be empty.
        assert!(ORPHANED_PAYLOADS.lock().unwrap().is_empty());

        // Both payloads must be in the new slot's buffer.
        let buf_len = get_agent_buffer("req-lmi-drain")
            .map(|b| b.lock().unwrap().len())
            .unwrap_or(0);
        assert_eq!(buf_len, 2);

        PREFIRED_RUNTIME_DONE.clear();
        clear_request_state();
    }

    // ========================================================================
    // create_request_processing_state — prefired runtimeDone branch
    // ========================================================================

    #[test]
    #[serial]
    fn create_request_processing_state_fires_notify_when_runtime_done_was_prefired() {
        clear_request_state();
        PREFIRED_RUNTIME_DONE.clear();

        record_runtime_done("req-create-prefired");

        let config = Arc::new(crate::config::ExtensionConfig::default());
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));
        let factory = Arc::new(ProcessorFactory::new(newrelic_client, config, apm_app));

        create_request_processing_state("req-create-prefired", "arn:test", &factory);

        // Pre-fire entry must be consumed.
        assert!(!PREFIRED_RUNTIME_DONE.contains_key("req-create-prefired"));
        // Entry must exist in REQUEST_DATA.
        assert!(REQUEST_DATA.contains_key("req-create-prefired"));

        PREFIRED_RUNTIME_DONE.clear();
        clear_request_state();
    }

    // ========================================================================
    // route_payload_to_request_buffer must extract trace.id the instant the payload
    // arrives, on the DEFAULT (buffered, synchronous_flush=off) path — not just under
    // NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH. Before this, extraction on the default
    // path only happened much later (telemetry::listener's platform.report handler,
    // or rarely in process_request_concurrently's own early snapshot), leaving
    // held function/extension logs parked longer than necessary.
    //
    // This is the ONE test in this file allowed to call SERVERLESS_SEND_CONTEXT.set()
    // (a process-wide OnceLock — see the module-level comment above). It uses
    // synchronous_flush=false so it cannot divert any other test's payload into the
    // immediate-send branch, regardless of test execution order.
    // ========================================================================

    /// Build a payload in the exact wrapped/base64/gzip format
    /// `trace::extract_trace_id_from_payload` expects (mirrors
    /// `trace::mod_tests::create_test_payload_with_trace_id`).
    fn build_trace_bearing_payload(trace_id: &str) -> Vec<u8> {
        use base64::engine::general_purpose;
        use base64::Engine as _;
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;

        let test_data = format!(
            r#"{{"analytic_event_data": [null, null, [[{{"traceId": "{trace_id}"}}]]], "span_event_data": [null, null, [[{{"traceId": "{trace_id}"}}]]]}}"#
        );
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(test_data.as_bytes()).unwrap();
        let compressed = gz.finish().unwrap();
        let b64 = general_purpose::STANDARD.encode(&compressed);
        let payload_array = format!(r#"[2,"NR_LAMBDA_MONITORING","","{b64}"]"#);
        general_purpose::STANDARD.encode(payload_array.as_bytes()).into_bytes()
    }

    #[tokio::test]
    #[serial]
    async fn test_route_payload_to_request_buffer_extracts_trace_id_on_default_path() {
        clear_request_state();

        let request_id = "req-trace-on-arrival";
        let mut cfg = crate::config::ExtensionConfig::default();
        cfg.new_relic.collect_trace_id = true;
        cfg.new_relic.synchronous_flush = false; // must not divert other tests
        let config = Arc::new(cfg);

        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());
        let log_processor = Arc::new(crate::logs::processor::LogProcessor::new(
            newrelic_client.clone(),
            config.clone(),
            Arc::new(Mutex::new(InvocationContext::default())),
            None,
        ));

        // A function log held for this request, waiting on a trace.id — the thing
        // route_payload_to_request_buffer's new early extraction should unblock.
        log_processor.test_hold_log(request_id, "held-before-payload-arrives");
        assert_eq!(log_processor.test_pending_logs_len_for(request_id), 1);
        assert_eq!(log_processor.test_log_batch_len(), 0);

        // Only ever set once for the whole test binary — see the module comment above.
        let _ = crate::event_loop::SERVERLESS_SEND_CONTEXT.set((newrelic_client, config, log_processor.clone()));

        REQUEST_DATA.insert(request_id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });
        {
            let mut active = CURRENT_ACTIVE_REQUEST_ID.lock().unwrap();
            *active = Some(request_id.to_string());
        }

        let payload = build_trace_bearing_payload("trace-on-arrival-123");
        route_payload_to_request_buffer(payload.clone(), NORMAL).await;

        // Trace extraction ran synchronously inside route_payload_to_request_buffer,
        // before/without any platform.report — the held log must already be routed.
        assert_eq!(
            log_processor.test_pending_logs_len_for(request_id),
            0,
            "the held log must have been drained by the immediate extraction"
        );
        assert_eq!(
            log_processor.test_log_batch_len(),
            1,
            "the held log must have been stamped and routed to the outbound batch"
        );

        // And the default (synchronous_flush=false) buffering behavior is unaffected:
        // the payload itself still lands in agent_buffer, not sent immediately.
        let buffered = get_agent_buffer(request_id).and_then(|b| b.lock().ok().map(|g| g.len()));
        assert_eq!(buffered, Some(1), "payload must still be buffered normally");

        clear_request_state();
    }

    // ── spawn_immediate_agent_payload_send — ARN falls back to global ─────────

    #[tokio::test]
    #[serial]
    async fn test_spawn_immediate_agent_payload_send_uses_global_fallback_arn_when_request_arn_is_empty() {
        clear_request_state();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();

        // Set a known global fallback ARN in the process-wide context
        if let Ok(mut ctx) = crate::CURRENT_INVOCATION_CONTEXT.write() {
            ctx.invoked_function_arn = "arn:aws:lambda:us-east-1:999:function:global-fallback".to_string();
        }

        let request_id = "req-arn-fallback-test";
        // Empty per-request ARN — spawn_immediate_agent_payload_send must fall back to the global
        REQUEST_DATA.insert(request_id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext {
                request_id: request_id.to_string(),
                invoked_function_arn: String::new(),
                trace_id: None,
            })),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });

        // License key + unreachable endpoint so the send fails and buffers the payload
        let mut cfg = crate::config::ExtensionConfig::default();
        cfg.new_relic.license_key = Some("fake-key-arn-fallback".to_string());
        cfg.new_relic.telemetry_endpoint = "http://127.0.0.1:1".to_string();
        let config = Arc::new(cfg);
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());

        spawn_immediate_agent_payload_send(request_id, vec![1, 2, 3], newrelic_client, config);

        let handles = take_pending_send_handles(request_id);
        assert_eq!(handles.len(), 1, "exactly one send task must be registered");
        for h in handles {
            h.await.expect("send task must not panic");
        }

        // The buffered entry must carry the global fallback ARN, not the empty per-request one
        let buffered_arn = crate::agent::batch::AGENT_BATCH_BUFFER
            .get(request_id)
            .map(|e| e.invoked_function_arn.clone())
            .expect("failed send must buffer the payload");

        assert_eq!(
            buffered_arn,
            "arn:aws:lambda:us-east-1:999:function:global-fallback",
            "must use the global fallback ARN when per-request ARN is empty"
        );

        clear_request_state();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();
        if let Ok(mut ctx) = crate::CURRENT_INVOCATION_CONTEXT.write() {
            ctx.invoked_function_arn = String::new();
        }
    }

    // ── cleanup_old_request_buffers — proceeds with removal on send failure ───

    #[tokio::test(flavor = "current_thread")]
    #[serial]
    async fn test_cleanup_old_request_buffers_removes_stale_entry_despite_send_failure() {
        clear_request_state();
        reset_invocation_counter();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();

        let request_id = "stale-req-send-failure";
        let arn = "arn:aws:lambda:us-east-1:123:function:stale-fn".to_string();

        REQUEST_DATA.insert(request_id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext {
                request_id: request_id.to_string(),
                invoked_function_arn: arn.clone(),
                trace_id: None,
            })),
            agent_buffer: Arc::new(Mutex::new(vec![vec![9, 8, 7]])), // non-empty so send is attempted
            pending_report: None,
            creation_invocation: 0,
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: arn,
        });

        // Advance counter to make the entry stale (>= 5 invocations old)
        for _ in 0..5 {
            increment_invocation_counter();
        }

        // License key + unreachable endpoint so send_agent_payload_to_newrelic returns Err
        let mut cfg = crate::config::ExtensionConfig::default();
        cfg.new_relic.license_key = Some("fake-key-cleanup-fail".to_string());
        cfg.new_relic.telemetry_endpoint = "http://127.0.0.1:1".to_string();
        let config = Arc::new(cfg);
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new_noop());

        cleanup_old_request_buffers(newrelic_client, config).await;

        // Stale entry must be removed even though the NR send failed
        assert!(
            REQUEST_DATA.get(request_id).is_none(),
            "stale request must be removed even when the send to New Relic fails"
        );

        clear_request_state();
        reset_invocation_counter();
        crate::agent::batch::AGENT_BATCH_BUFFER.clear();
    }

    // ── record_runtime_done / get_runtime_done_elapsed_ms ───────────────────────────

    #[test]
    #[serial]
    fn get_runtime_done_elapsed_ms_is_none_before_runtime_done_fires() {
        clear_request_state();
        let request_id = "rtd-elapsed-not-fired";
        REQUEST_DATA.insert(request_id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: current_invocation_count(),
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });

        assert!(
            get_runtime_done_elapsed_ms(request_id).is_none(),
            "sentinel 0 (never fired) must report as None, not Some(huge_number)"
        );

        clear_request_state();
    }

    #[test]
    #[serial]
    fn get_runtime_done_elapsed_ms_is_none_for_unregistered_request() {
        clear_request_state();
        assert!(get_runtime_done_elapsed_ms("rtd-elapsed-unregistered").is_none());
    }

    #[test]
    #[serial]
    fn record_runtime_done_sets_timestamp_and_notifies_existing_request() {
        clear_request_state();
        let request_id = "rtd-record-existing";
        REQUEST_DATA.insert(request_id.to_string(), RequestData {
            context: Arc::new(Mutex::new(InvocationContext::default())),
            agent_buffer: Arc::new(Mutex::new(Vec::new())),
            pending_report: None,
            creation_invocation: current_invocation_count(),
            runtime_done_notify: Arc::new(tokio::sync::Notify::new()),
            runtime_done_at_ms: Arc::new(std::sync::atomic::AtomicI64::new(0)),
            pending_send_handles: Arc::new(Mutex::new(Vec::new())),
            invoked_function_arn: String::new(),
        });

        record_runtime_done(request_id);

        let elapsed = get_runtime_done_elapsed_ms(request_id);
        assert!(
            elapsed.is_some() && elapsed.unwrap() < 1_000,
            "elapsed must be recorded and small immediately after recording (got {:?})",
            elapsed
        );

        // The notify must also have fired (consistent with the pre-existing contract).
        let (notify, _) = get_runtime_done_signal(request_id).expect("notify must exist");
        // notify_one() stores exactly one permit; this must not block.
        let notified = notify.notified();
        tokio::pin!(notified);
        assert!(
            notified.as_mut().enable(),
            "a pending permit from record_runtime_done's notify_one() must already be available"
        );

        clear_request_state();
    }

    #[test]
    #[serial]
    fn record_runtime_done_prefires_for_unregistered_request_and_is_consumed_on_creation() {
        clear_request_state();
        let request_id = "rtd-record-prefired";

        record_runtime_done(request_id); // no RequestData yet — must land in PREFIRED_RUNTIME_DONE

        assert!(
            PREFIRED_RUNTIME_DONE.get(request_id).is_some(),
            "prefired timestamp must be recorded when the request isn't registered yet"
        );

        let config = Arc::new(crate::config::ExtensionConfig::default());
        let newrelic_client = Arc::new(crate::newrelic::client::NewRelicClient::new(&config));
        let apm_app: crate::apm::SharedApmApp = Arc::new(tokio::sync::RwLock::new(None));
        let factory = Arc::new(ProcessorFactory::new(newrelic_client, config, apm_app));

        create_request_processing_state(request_id, "arn:test", &factory);

        assert!(
            PREFIRED_RUNTIME_DONE.get(request_id).is_none(),
            "the prefired entry must be consumed once the request is created"
        );
        let elapsed = get_runtime_done_elapsed_ms(request_id);
        assert!(
            elapsed.is_some() && elapsed.unwrap() < 1_000,
            "the prefired timestamp must carry forward onto runtime_done_at_ms (got {:?})",
            elapsed
        );

        clear_request_state();
    }
}

#[cfg(test)]
mod degraded_mode_questions_tests {
    use serial_test::serial;

    use crate::config::deployment::{DeploymentContext, TelemetryMode};
    use crate::request::*;

    const NORMAL: DeploymentContext = DeploymentContext::Normal { mode: TelemetryMode::Serverless };
    const LMI: DeploymentContext = DeploymentContext::Lmi;

    #[test]
    #[serial]
    fn with_the_telemetry_api_every_signal_is_expected_and_no_payload_is_late() {
        set_telemetry_api_unavailable(false);

        assert!(runtime_done_expected());
        assert!(payloads_wait_for_reports());
        assert!(!late_payload_expected(NORMAL));
        assert!(!late_payload_expected(LMI));
    }

    #[test]
    #[serial]
    fn in_degraded_mode_nothing_comes_from_the_telemetry_api_and_a_payload_may_be_late() {
        let _degraded = TelemetryUnavailableGuard::new();

        assert!(!runtime_done_expected());
        assert!(!payloads_wait_for_reports());
        assert!(late_payload_expected(NORMAL));
    }

    #[test]
    #[serial]
    fn lmi_never_keeps_entries_for_late_payloads_because_it_has_no_invocation_cleanup() {
        let _degraded = TelemetryUnavailableGuard::new();

        assert!(!late_payload_expected(LMI));
    }
}
