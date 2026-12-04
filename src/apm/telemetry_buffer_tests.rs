// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::apm::collector::CollectorError;
use serde_json::json;
use serial_test::serial;

fn old_item(telemetry_type: &str) -> FailedTelemetry {
    FailedTelemetry {
        telemetry_type: telemetry_type.into(),
        data: vec![json!(null), json!({})],
        request_id: "req-old".into(),
        run_id: "run-old".into(),
        collector_host: "127.0.0.1:1".into(),
        // > 60 minutes ago → should be dropped by the age check
        failed_at: chrono::Utc::now() - chrono::TimeDelta::try_minutes(65).unwrap(),
        retry_count: 0,
    }
}

fn fresh_item(telemetry_type: &str) -> FailedTelemetry {
    FailedTelemetry {
        telemetry_type: telemetry_type.into(),
        data: vec![json!(null), json!({})],
        request_id: "req-1".into(),
        run_id: "run-1".into(),
        collector_host: "127.0.0.1:1".into(),
        failed_at: chrono::Utc::now(),
        retry_count: 0,
    }
}

fn push_item(item: FailedTelemetry) {
    if let Ok(mut b) = FAILED_TELEMETRY_BUFFER.lock() {
        b.push(item);
    }
}

fn clear() {
    if let Ok(mut b) = FAILED_TELEMETRY_BUFFER.lock() {
        b.clear();
    }
}

#[test]
#[serial]
fn buffers_and_counts() {
    clear();
    buffer_failed_telemetry(
        "metric_data".into(),
        vec![json!(null), json!({"m": 1})],
        "req".into(),
        "run".into(),
        "host".into(),
    );
    assert_eq!(get_buffer_count(), 1);
    clear();
}

#[test]
#[serial]
fn buffered_request_ids_are_distinct_and_sorted() {
    clear();
    // Two items for req-b, one for req-a → distinct {req-a, req-b}.
    for (id, ty) in [("req-b", "metric_data"), ("req-a", "span_event_data"), ("req-b", "log_event_data")] {
        buffer_failed_telemetry(ty.into(), vec![json!({})], id.into(), "run".into(), "host".into());
    }
    assert_eq!(buffered_request_ids(), vec!["req-a".to_string(), "req-b".to_string()]);
    clear();
}

#[test]
#[serial]
fn caps_buffer_size_by_evicting_oldest() {
    clear();
    for i in 0..(max_buffered_items() + 25) {
        buffer_failed_telemetry(
            "metric_data".into(),
            vec![json!(null)],
            format!("req-{i}"),
            "run".into(),
            "host".into(),
        );
    }
    assert_eq!(get_buffer_count(), max_buffered_items(), "must never exceed cap");
    clear();
}

#[test]
fn the_cap_is_30_in_the_default_tier() {
    assert_eq!(max_buffered_items_for(crate::send::SendTier::Default), 30);
}

#[test]
fn the_cap_is_15_in_the_high_tier() {
    assert_eq!(max_buffered_items_for(crate::send::SendTier::High), 15);
}

#[test]
fn synthesized_error_sentinel_is_distinct() {
    // Must not collide with agent-originated error_event_data, which routes
    // through send_apm_telemetry with a different wire format.
    assert_ne!(SYNTHESIZED_ERROR_EVENTS, "error_event_data");
}

fn make_item() -> FailedTelemetry {
    FailedTelemetry {
        telemetry_type: "metric_data".into(),
        data: vec![],
        request_id: "req-1".into(),
        run_id: "run-1".into(),
        collector_host: "host".into(),
        failed_at: chrono::Utc::now(),
        retry_count: 0,
    }
}

// Mirrors the retry-slot decision in retry_buffered_telemetry's Err branch.
fn apply_retry_decision(mut item: FailedTelemetry, err: &anyhow::Error) -> Option<FailedTelemetry> {
    let is_restart = err
        .downcast_ref::<CollectorError>()
        .map(|ce| matches!(ce, CollectorError::RestartException))
        .unwrap_or(false);
    if is_restart {
        Some(item)
    } else {
        item.retry_count += 1;
        if item.retry_count < 10 { Some(item) } else { None }
    }
}

#[test]
fn restart_exception_never_hits_retry_cap() {
    let err = anyhow::Error::new(CollectorError::RestartException);
    let mut item = make_item();
    for _ in 0..15 {
        item = apply_retry_decision(item, &err)
            .expect("RestartException must never drop the item");
    }
    assert_eq!(item.retry_count, 0, "retry_count must stay 0 — no slot consumed on 409/401");
}

#[test]
fn generic_error_drops_after_ten_retries() {
    let err = anyhow::anyhow!("connection refused");
    let mut item = make_item();
    for attempt in 1..=9 {
        item = apply_retry_decision(item, &err)
            .unwrap_or_else(|| panic!("item must survive attempt {}", attempt));
        assert_eq!(item.retry_count, attempt);
    }
    assert!(
        apply_retry_decision(item, &err).is_none(),
        "item must be dropped after 10 attempts"
    );
}

#[test]
fn restart_exception_is_detected_by_downcast() {
    let e = anyhow::Error::new(CollectorError::RestartException)
        .context("Collector returned 409 for metric_data");
    let is_restart = e
        .downcast_ref::<CollectorError>()
        .map(|ce| matches!(ce, CollectorError::RestartException))
        .unwrap_or(false);
    assert!(is_restart);
}

#[test]
fn non_collector_error_is_not_detected_as_restart() {
    let e = anyhow::anyhow!("connection refused");
    let is_restart = e
        .downcast_ref::<CollectorError>()
        .map(|ce| matches!(ce, CollectorError::RestartException))
        .unwrap_or(false);
    assert!(!is_restart);
}

#[test]
#[serial]
fn restart_rebuffer_respects_cap() {
    clear();
    // Fill buffer to exactly the cap via the normal path.
    for i in 0..max_buffered_items() {
        buffer_failed_telemetry(
            "metric_data".into(),
            vec![json!({"seq": i})],
            format!("req-{}", i),
            "run".into(),
            "host".into(),
        );
    }
    assert_eq!(get_buffer_count(), max_buffered_items());

    // Simulate apply_retry_decision with RestartException — mirrors the
    // is_restart re-buffer branch in retry_buffered_telemetry.
    let err = anyhow::Error::new(CollectorError::RestartException);
    // A request id not yet buffered, so the push is a new invocation over the cap.
    let item = FailedTelemetry { request_id: "req-new".into(), ..make_item() };
    let result = apply_retry_decision(item, &err);
    assert!(result.is_some(), "RestartException must not drop the item");

    // Re-buffer through the production helper to verify the cap.
    if let Ok(mut buffer) = FAILED_TELEMETRY_BUFFER.lock() {
        push_capped(&mut buffer, result.unwrap(), max_buffered_items());
    }

    assert_eq!(
        get_buffer_count(),
        max_buffered_items(),
        "buffer must not exceed cap after re-buffering a RestartException item"
    );
    clear();
}

// ── retry_buffered_telemetry ──────────────────────────────────────────────────

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_empty_buffer_is_noop() {
    clear();
    let client = crate::newrelic::tls_fallback::test_client();
    retry_buffered_telemetry(&client, "key", None, None).await;
    assert_eq!(get_buffer_count(), 0);
}

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_connection_refused_rebuffers_item() {
    clear();
    push_item(fresh_item("metric_data"));
    assert_eq!(get_buffer_count(), 1);

    let client = crate::newrelic::tls_fallback::test_client();
    retry_buffered_telemetry(&client, "key", None, None).await;

    // Connection refused → generic error → re-buffered with retry_count incremented.
    assert_eq!(get_buffer_count(), 1);
    if let Ok(b) = FAILED_TELEMETRY_BUFFER.lock() {
        assert_eq!(b[0].retry_count, 1);
    }
    clear();
}

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_override_run_id_and_host_are_used() {
    // Stored run_id/host are irrelevant; current_run_id and current_collector_host
    // override them for the HTTP call (lines 131-132).
    clear();
    push_item(FailedTelemetry {
        telemetry_type: "span_event_data".into(),
        data: vec![json!(null), json!({})],
        request_id: "req-override".into(),
        run_id: "old-run".into(),
        collector_host: "old-host".into(),
        failed_at: chrono::Utc::now(),
        retry_count: 0,
    });

    let client = crate::newrelic::tls_fallback::test_client();
    // current_collector_host points to a refusing port so the call fails and re-buffers.
    retry_buffered_telemetry(&client, "key", Some("new-run"), Some("127.0.0.1:1")).await;

    assert_eq!(get_buffer_count(), 1);
    // The stored run_id/host are unchanged — only the call used the overrides.
    if let Ok(b) = FAILED_TELEMETRY_BUFFER.lock() {
        assert_eq!(b[0].run_id, "old-run");
        assert_eq!(b[0].collector_host, "old-host");
        assert_eq!(b[0].retry_count, 1);
    }
    clear();
}

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_drops_item_older_than_one_hour() {
    clear();
    push_item(old_item("log_event_data"));
    assert_eq!(get_buffer_count(), 1);

    let client = crate::newrelic::tls_fallback::test_client();
    retry_buffered_telemetry(&client, "key", None, None).await;

    // Age > 60 minutes → dropped, not re-buffered.
    assert_eq!(get_buffer_count(), 0);
}

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_unknown_type_is_skipped_and_dropped() {
    clear();
    push_item(fresh_item("totally_unknown_type"));

    let client = crate::newrelic::tls_fallback::test_client();
    retry_buffered_telemetry(&client, "key", None, None).await;

    // Unknown type hits the `_ => { warn!(...); continue; }` arm — item is dropped.
    assert_eq!(get_buffer_count(), 0);
}

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_synthesized_error_events_connection_refused() {
    clear();
    push_item(fresh_item(SYNTHESIZED_ERROR_EVENTS));

    let client = crate::newrelic::tls_fallback::test_client();
    retry_buffered_telemetry(&client, "key", None, None).await;

    // send_error_events path → connection refused → re-buffered with retry_count=1.
    assert_eq!(get_buffer_count(), 1);
    if let Ok(b) = FAILED_TELEMETRY_BUFFER.lock() {
        assert_eq!(b[0].retry_count, 1);
    }
    clear();
}

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_drops_after_ten_retries() {
    clear();
    // Push item that has already been retried 9 times (one below the drop threshold).
    push_item(FailedTelemetry {
        telemetry_type: "error_data".into(),
        data: vec![json!(null), json!({})],
        request_id: "req-max".into(),
        run_id: "run-max".into(),
        collector_host: "127.0.0.1:1".into(),
        failed_at: chrono::Utc::now(),
        retry_count: 9,
    });
    assert_eq!(get_buffer_count(), 1);

    let client = crate::newrelic::tls_fallback::test_client();
    retry_buffered_telemetry(&client, "key", None, None).await;

    // retry_count bumps to 10 → 10 < 10 is false → item is dropped.
    assert_eq!(get_buffer_count(), 0);
}

#[tokio::test]
#[serial]
async fn retry_buffered_telemetry_covers_remaining_command_types() {
    // Exercise the remaining match arms in the command mapping.
    for telemetry_type in [
        "error_event_data",
        "analytic_event_data",
        "custom_event_data",
        "transaction_sample_data",
        "sql_trace_data",
    ] {
        clear();
        push_item(fresh_item(telemetry_type));
        let client = crate::newrelic::tls_fallback::test_client();
        retry_buffered_telemetry(&client, "key", None, None).await;
        // Each type routes to a known command → connection refused → re-buffered.
        assert_eq!(get_buffer_count(), 1, "type '{telemetry_type}' should re-buffer on failure");
        clear();
    }
}

#[test]
fn push_capped_never_exceeds_cap_and_evicts_oldest_by_failed_at() {
    let at = |m: i64| FailedTelemetry {
        request_id: format!("r{m}"),
        failed_at: chrono::Utc::now() - chrono::TimeDelta::try_minutes(m).unwrap(),
        ..fresh_item("metric_data")
    };
    let mut buf = vec![at(5), at(3)];
    // A re-buffered older item lands last but must still be the one evicted.
    push_capped(&mut buf, at(10), 2);
    assert_eq!(buf.len(), 2);
    assert!(buf.iter().all(|i| i.request_id != "r10"));
    push_capped(&mut buf, at(1), 2);
    assert_eq!(buf.len(), 2);
    assert!(buf.iter().all(|i| i.request_id != "r5"), "oldest evicted first");
}

// The cap counts invocations (request ids), like the agent payload buffer, so it matches the
// breaker's 3N rule: one invoke buffers one item per telemetry type.
fn item_of(request_id: &str, telemetry_type: &str, minutes_ago: i64) -> FailedTelemetry {
    FailedTelemetry {
        request_id: request_id.into(),
        failed_at: chrono::Utc::now() - chrono::TimeDelta::try_minutes(minutes_ago).unwrap(),
        ..fresh_item(telemetry_type)
    }
}

const SIX_TYPES: [&str; 6] =
    ["metric_data", "analytic_event_data", "span_event_data", "error_event_data", "error_data", "transaction_sample_data"];

#[test]
fn push_capped_counts_one_request_with_six_types_as_one() {
    let mut buf = Vec::new();
    for ty in SIX_TYPES {
        push_capped(&mut buf, item_of("r1", ty, 1), 1);
    }
    assert_eq!(buf.len(), 6, "all six types of one request fit a cap of 1");
}

#[test]
fn push_capped_evicts_all_items_of_the_oldest_request_together() {
    let mut buf = Vec::new();
    for ty in SIX_TYPES {
        push_capped(&mut buf, item_of("old", ty, 10), 2);
    }
    push_capped(&mut buf, item_of("mid", "metric_data", 5), 2);
    assert_eq!(buf.len(), 7, "two requests fit a cap of 2");
    push_capped(&mut buf, item_of("new", "metric_data", 1), 2);
    let ids: std::collections::BTreeSet<&str> = buf.iter().map(|i| i.request_id.as_str()).collect();
    assert_eq!(ids, ["mid", "new"].into_iter().collect(), "every item of the oldest request goes");
    assert_eq!(buf.len(), 2);
}

#[test]
fn push_capped_rebuffering_a_known_request_evicts_nothing() {
    let mut buf = vec![item_of("a", "metric_data", 5), item_of("b", "metric_data", 3)];
    push_capped(&mut buf, item_of("a", "span_event_data", 1), 2);
    assert_eq!(buf.len(), 3, "a known request id does not add an invocation");
}

// ── one invocation per invoke, newest first ───────────────────────────────────

fn item_for(request_id: &str, telemetry_type: &str) -> FailedTelemetry {
    let mut item = fresh_item(telemetry_type);
    item.request_id = request_id.into();
    item
}

/// The request ids in buffer order, oldest first.
fn buffered_order() -> Vec<String> {
    FAILED_TELEMETRY_BUFFER
        .lock()
        .map(|b| b.iter().map(|i| i.request_id.clone()).collect())
        .unwrap_or_default()
}

fn retry_count_of(request_id: &str) -> Vec<usize> {
    FAILED_TELEMETRY_BUFFER
        .lock()
        .map(|b| b.iter().filter(|i| i.request_id == request_id).map(|i| i.retry_count).collect())
        .unwrap_or_default()
}

#[test]
fn take_newest_invocation_takes_every_type_of_the_newest_request_and_leaves_the_rest() {
    let mut buf = vec![
        item_for("req-1", "metric_data"),
        item_for("req-2", "metric_data"),
        item_for("req-3", "metric_data"),
        item_for("req-3", "span_event_data"),
        item_for("req-3", "error_data"),
    ];
    let taken = take_newest_invocation(&mut buf);
    assert_eq!(taken.len(), 3, "all three types of the newest invocation");
    assert!(taken.iter().all(|i| i.request_id == "req-3"));
    let left: Vec<&str> = buf.iter().map(|i| i.request_id.as_str()).collect();
    assert_eq!(left, ["req-1", "req-2"], "older invocations stay buffered, in order");
}

#[test]
fn take_newest_invocation_gathers_items_of_the_newest_request_that_are_not_adjacent() {
    // A re-buffered item of the newest request can land after another request's item.
    let mut buf = vec![
        item_for("req-2", "metric_data"),
        item_for("req-3", "metric_data"),
        item_for("req-2", "span_event_data"),
        item_for("req-3", "span_event_data"),
    ];
    let taken = take_newest_invocation(&mut buf);
    assert_eq!(taken.len(), 2);
    assert!(taken.iter().all(|i| i.request_id == "req-3"));
    assert_eq!(buf.len(), 2);
    assert!(buf.iter().all(|i| i.request_id == "req-2"));
}

#[test]
fn take_newest_invocation_from_an_empty_buffer_returns_nothing() {
    let mut buf: Vec<FailedTelemetry> = Vec::new();
    assert!(take_newest_invocation(&mut buf).is_empty());
}

#[test]
fn push_capped_at_puts_the_item_at_the_oldest_end_on_request() {
    let mut buf = vec![item_for("req-1", "metric_data"), item_for("req-2", "metric_data")];
    push_capped_at(&mut buf, item_for("req-3", "metric_data"), 10, true);
    assert_eq!(buf[0].request_id, "req-3", "front = oldest end");
    let mut buf = vec![item_for("req-1", "metric_data")];
    push_capped_at(&mut buf, item_for("req-3", "metric_data"), 10, false);
    assert_eq!(buf.last().map(|i| i.request_id.as_str()), Some("req-3"), "default = newest end");
}

/// The invoke-time retry touches only the newest invocation. Connection refused makes every send fail,
/// so a retry shows up as `retry_count` going up.
#[tokio::test]
#[serial]
async fn newest_retry_only_touches_the_newest_invocation() {
    clear();
    for id in ["req-1", "req-2", "req-3"] {
        push_item(item_for(id, "metric_data"));
        push_item(item_for(id, "span_event_data"));
    }
    let client = crate::newrelic::tls_fallback::test_client();

    retry_newest_buffered_telemetry(&client, "key", None, None).await;

    assert_eq!(get_buffer_count(), 6, "nothing lost");
    assert_eq!(retry_count_of("req-3"), vec![1, 1], "the newest invocation was retried (both types)");
    assert_eq!(retry_count_of("req-2"), vec![0, 0], "an older invocation was NOT retried");
    assert_eq!(retry_count_of("req-1"), vec![0, 0], "an older invocation was NOT retried");
    clear();
}

/// 15th, 14th, 13th: each invoke retries the next newest, and a failed one does not block the older ones.
#[tokio::test]
#[serial]
async fn newest_retry_walks_back_one_invocation_per_call() {
    clear();
    for id in ["req-1", "req-2", "req-3"] {
        push_item(item_for(id, "metric_data"));
    }
    let client = crate::newrelic::tls_fallback::test_client();

    retry_newest_buffered_telemetry(&client, "key", None, None).await; // req-3 fails
    assert_eq!(buffered_order()[0], "req-3", "the failed invocation went to the oldest end");

    retry_newest_buffered_telemetry(&client, "key", None, None).await; // now req-2
    assert_eq!(retry_count_of("req-2"), vec![1]);
    assert_eq!(retry_count_of("req-1"), vec![0]);
    assert_eq!(retry_count_of("req-3"), vec![1], "req-3 was not retried a second time");

    retry_newest_buffered_telemetry(&client, "key", None, None).await; // now req-1
    assert_eq!(retry_count_of("req-1"), vec![1]);
    assert_eq!(get_buffer_count(), 3, "nothing lost");
    clear();
}

/// A delivered (or dropped) newest invocation leaves the older ones untouched. An unknown type is
/// dropped without a send, which stands in for a delivered one.
#[tokio::test]
#[serial]
async fn newest_retry_consumes_only_the_newest_invocation_when_it_does_not_fail() {
    clear();
    push_item(item_for("req-1", "metric_data"));
    push_item(item_for("req-2", "metric_data"));
    push_item(item_for("req-3", "not_a_real_type"));
    let client = crate::newrelic::tls_fallback::test_client();

    retry_newest_buffered_telemetry(&client, "key", None, None).await;

    assert_eq!(buffered_order(), ["req-1", "req-2"], "only req-3 left the buffer");
    assert_eq!(retry_count_of("req-1"), vec![0]);
    assert_eq!(retry_count_of("req-2"), vec![0]);
    clear();
}

#[tokio::test]
#[serial]
async fn newest_retry_on_an_empty_buffer_is_a_noop() {
    clear();
    let client = crate::newrelic::tls_fallback::test_client();
    retry_newest_buffered_telemetry(&client, "key", None, None).await;
    assert_eq!(get_buffer_count(), 0);
}

/// Shutdown keeps the full flush: every invocation is retried.
#[tokio::test]
#[serial]
async fn full_retry_still_touches_every_invocation() {
    clear();
    for id in ["req-1", "req-2", "req-3"] {
        push_item(item_for(id, "metric_data"));
    }
    let client = crate::newrelic::tls_fallback::test_client();

    retry_buffered_telemetry(&client, "key", None, None).await;

    for id in ["req-1", "req-2", "req-3"] {
        assert_eq!(retry_count_of(id), vec![1], "{id} must be retried by the shutdown flush");
    }
    clear();
}
