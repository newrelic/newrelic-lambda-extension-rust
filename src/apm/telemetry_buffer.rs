// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Buffer for failed telemetry in APM mode
//!
//! Stores individual telemetry types that fail to send to the APM collector
//! and retries them in subsequent invocations or during shutdown.

use chrono::{DateTime, Utc};
use once_cell::sync::Lazy;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use crate::send::concurrent::{join_all_concurrently, BoxedFuture};
use tracing::{debug, error, warn};

/// Sentinel telemetry type for *synthesized* error events (timeout/fault errors).
/// These use the `send_error_events` wire format (`[run_id, {meta}, [events]]`),
/// which differs from agent-originated `error_event_data` that flows through
/// `send_apm_telemetry`. Routed specially in the retry loop.
pub const SYNTHESIZED_ERROR_EVENTS: &str = "__synthesized_error_event_data";

/// Hard cap on buffered invocations (distinct request ids) to bound memory during a sustained
/// collector failure on a high-traffic function. When full, the oldest invocation is evicted.
fn max_buffered_items() -> usize {
    // Resolved once: from_env warns on a bad value and this runs under the buffer lock.
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| max_buffered_items_for(crate::send::SendTier::from_env()))
}

/// Push `item`, then, if more than `cap` request ids are buffered, drop every item of the oldest
/// one (by `failed_at`). The cap counts invocations like the agent payload buffer, so it matches
/// the breaker's 3N rule. Used by both the fresh-failure and re-buffer paths.
fn push_capped(buffer: &mut Vec<FailedTelemetry>, item: FailedTelemetry, cap: usize) {
    push_capped_at(buffer, item, cap, false);
}

/// Like `push_capped`. `to_oldest_end` puts the item at the front instead of the back. A
/// one-invoke retry that fails uses it, so an invocation that keeps failing cannot sit in the
/// newest slot and block every older one: the next invoke tries the next newest.
fn push_capped_at(buffer: &mut Vec<FailedTelemetry>, item: FailedTelemetry, cap: usize, to_oldest_end: bool) {
    if to_oldest_end {
        buffer.insert(0, item);
    } else {
        buffer.push(item);
    }
    let ids: std::collections::HashSet<&str> = buffer.iter().map(|i| i.request_id.as_str()).collect();
    if ids.len() > cap {
        if let Some(oldest) = buffer.iter().min_by_key(|i| i.failed_at).map(|i| i.request_id.clone()) {
            let types: Vec<String> = buffer.iter().filter(|i| i.request_id == oldest).map(|i| i.telemetry_type.clone()).collect();
            buffer.retain(|i| i.request_id != oldest);
            warn!(
                "Telemetry buffer full ({} invocations) - dropping {} item(s) of request {} (the oldest): {}",
                cap, types.len(), oldest, types.join(",")
            );
        }
    }
}

/// 15 in the high tier, 30 otherwise.
fn max_buffered_items_for(tier: crate::send::SendTier) -> usize {
    crate::send::circuit_breaker::buffer_cap_for(tier)
}

/// Failed telemetry data that needs to be retried
#[derive(Debug, Clone)]
pub struct FailedTelemetry {
    pub telemetry_type: String,
    pub data: Vec<Value>,
    pub request_id: String,
    pub run_id: String,
    pub collector_host: String,
    pub failed_at: DateTime<Utc>,
    pub retry_count: usize,
}

/// Global buffer for failed telemetry (APM mode only)
pub static FAILED_TELEMETRY_BUFFER: Lazy<Arc<Mutex<Vec<FailedTelemetry>>>> =
    Lazy::new(|| Arc::new(Mutex::new(Vec::new())));

/// Add failed telemetry to buffer
pub fn buffer_failed_telemetry(
    telemetry_type: String,
    data: Vec<Value>,
    request_id: String,
    run_id: String,
    collector_host: String,
) {
    let failed_telemetry = FailedTelemetry {
        telemetry_type: telemetry_type.clone(),
        data,
        request_id: request_id.clone(),
        run_id,
        collector_host,
        failed_at: Utc::now(),
        retry_count: 0,
    };

    if let Ok(mut buffer) = FAILED_TELEMETRY_BUFFER.lock() {
        // Bound memory: evict oldest if at capacity (prefer keeping fresher telemetry).
        push_capped(&mut buffer, failed_telemetry, max_buffered_items());
        debug!(
            "APM mode: Buffered failed {} for request {} (total buffered: {})",
            telemetry_type,
            request_id,
            buffer.len()
        );
    } else {
        error!("Failed to lock telemetry buffer - data lost!");
    }
}

/// Take every item of the NEWEST invocation (the request id of the last item in the buffer) and
/// leave the rest buffered. The buffer is appended to as sends fail, so the newest are at the end.
fn take_newest_invocation(buffer: &mut Vec<FailedTelemetry>) -> Vec<FailedTelemetry> {
    let Some(newest) = buffer.last().map(|item| item.request_id.clone()) else {
        return Vec::new();
    };
    let (taken, kept): (Vec<_>, Vec<_>) = std::mem::take(buffer)
        .into_iter()
        .partition(|item| item.request_id == newest);
    *buffer = kept;
    taken
}

/// What happened to one buffered item during a retry pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RetryOutcome {
    Success,
    Failed,
    /// Dropped (too old, unknown type): neither a success nor a failure.
    Skipped,
}

/// Retry all buffered telemetry.
///
/// `current_run_id`/`current_collector_host`, when supplied, OVERRIDE the values
/// captured when the item was buffered. This is essential after a reconnect: the
/// buffered `run_id` is stale (the collector expired it / issued a restart), so
/// retrying with it would fail forever. Passing the live session's identifiers
/// lets buffered items succeed against the fresh connection. When `None` (e.g.
/// not connected), the stored values are used as a best-effort fallback.
pub async fn retry_buffered_telemetry(
    client: &crate::newrelic::tls_fallback::DualTlsClient,
    license_key: &str,
    current_run_id: Option<&str>,
    current_collector_host: Option<&str>,
) {
    retry_buffered_telemetry_inner(client, license_key, current_run_id, current_collector_host, false).await;
}

/// Invoke-time retry (both tiers): retry only the NEWEST invocation's buffered telemetry,
/// leaving the older ones for later invokes. Shutdown still flushes everything through
/// `retry_buffered_telemetry`.
pub async fn retry_newest_buffered_telemetry(
    client: &crate::newrelic::tls_fallback::DualTlsClient,
    license_key: &str,
    current_run_id: Option<&str>,
    current_collector_host: Option<&str>,
) {
    retry_buffered_telemetry_inner(client, license_key, current_run_id, current_collector_host, true).await;
}

/// `newest_only`: take only the newest invocation's items, and put a failed one back at the
/// oldest end.
async fn retry_buffered_telemetry_inner(
    client: &crate::newrelic::tls_fallback::DualTlsClient,
    license_key: &str,
    current_run_id: Option<&str>,
    current_collector_host: Option<&str>,
    newest_only: bool,
) {
    let failed_telemetry = {
        if let Ok(mut buffer) = FAILED_TELEMETRY_BUFFER.lock() {
            if newest_only {
                take_newest_invocation(&mut buffer)
            } else {
                std::mem::take(&mut *buffer)
            }
        } else {
            error!("Failed to lock telemetry buffer for retry");
            return;
        }
    };

    if failed_telemetry.is_empty() {
        debug!("No failed telemetry to retry");
        return;
    }

    debug!(
        "APM mode: Retrying {} buffered telemetry item(s)",
        failed_telemetry.len()
    );

    // Every item is retried at once: a timeout on one must not make the others wait behind it.
    let outcomes = join_all_concurrently(
        failed_telemetry
            .into_iter()
            .map(|mut item| {
                Box::pin(async move {
        // Check age - drop if older than 1 hour (Lambda container lifecycle is short)
        let age = Utc::now().signed_duration_since(item.failed_at);
        if age.num_minutes() > 60 {
            warn!(
                "Dropping {} telemetry that's too old ({} minutes) for request {}",
                item.telemetry_type,
                age.num_minutes(),
                item.request_id
            );
            return RetryOutcome::Skipped;
        }

        debug!(
            "Retrying {} for request {} (attempt {})",
            item.telemetry_type, item.request_id, item.retry_count + 1
        );

        let run_id = current_run_id.unwrap_or(item.run_id.as_str());
        let collector_host = current_collector_host.unwrap_or(item.collector_host.as_str());

        // Synthesized error events use a different wire format and send function.
        let result = if item.telemetry_type == SYNTHESIZED_ERROR_EVENTS {
            super::collector::send_error_events(
                client,
                license_key,
                collector_host,
                run_id,
                &item.data,
                &item.request_id,
            )
            .await
        } else {
            let command = match item.telemetry_type.as_str() {
                "metric_data" => super::collector::CMD_METRICS,
                "span_event_data" => super::collector::CMD_SPAN_EVENTS,
                "error_data" => super::collector::CMD_ERROR_DATA,
                "error_event_data" => super::collector::CMD_ERROR_EVENTS,
                "analytic_event_data" => super::collector::CMD_ANALYTIC_EVENTS,
                "custom_event_data" => super::collector::CMD_CUSTOM_EVENTS,
                "log_event_data" => super::collector::CMD_LOG_EVENTS,
                "transaction_sample_data" => super::collector::CMD_TRANSACTION_SAMPLES,
                "sql_trace_data" => super::collector::CMD_SLOW_SQLS,
                _ => {
                    warn!("Unknown telemetry type: {}", item.telemetry_type);
                    return RetryOutcome::Skipped;
                }
            };
            super::collector::send_apm_telemetry(
                client,
                license_key,
                collector_host,
                run_id,
                command,
                &item.data,
                &item.request_id,
            )
            .await
        };

        match result {
            Ok(()) => {
                debug!(
                    "Successfully retried {} for request {}",
                    item.telemetry_type, item.request_id
                );
                RetryOutcome::Success
            }
            Err(e) => {
                warn!(
                    "Failed to retry {} for request {}: {}",
                    item.telemetry_type, item.request_id, crate::newrelic::send_error::describe_anyhow(&e)
                );

                // 409/401: session expired — not a data error. Don't consume a retry slot;
                // the item will succeed once the session is re-established.
                let is_restart = e
                    .downcast_ref::<super::collector::CollectorError>()
                    .map(|ce| matches!(ce, super::collector::CollectorError::RestartException))
                    .unwrap_or(false);

                if is_restart {
                    if let Ok(mut buffer) = FAILED_TELEMETRY_BUFFER.lock() {
                        push_capped_at(&mut buffer, item, max_buffered_items(), newest_only);
                    }
                } else {
                    item.retry_count += 1;
                    if item.retry_count < 10 {
                        if let Ok(mut buffer) = FAILED_TELEMETRY_BUFFER.lock() {
                            push_capped_at(&mut buffer, item, max_buffered_items(), newest_only);
                        }
                    } else {
                        error!(
                            "Dropping {} after {} retry attempts for request {}",
                            item.telemetry_type, item.retry_count, item.request_id
                        );
                    }
                }
                RetryOutcome::Failed
            }
        }
                }) as BoxedFuture<'_, RetryOutcome>
            })
            .collect(),
    )
    .await;
    let retry_success_count = outcomes.iter().filter(|o| **o == RetryOutcome::Success).count();
    let retry_failed_count = outcomes.iter().filter(|o| **o == RetryOutcome::Failed).count();

    if retry_success_count > 0 || retry_failed_count > 0 {
        debug!(
            "APM telemetry retry results: {} successful, {} still failed",
            retry_success_count, retry_failed_count
        );
    }
}

/// Get count of buffered telemetry for monitoring
pub fn get_buffer_count() -> usize {
    FAILED_TELEMETRY_BUFFER
        .lock()
        .map(|buffer| buffer.len())
        .unwrap_or(0)
}

/// Distinct request_ids that still have un-sent buffered telemetry. Used by the
/// shutdown summary to report how many invocations' data was dropped.
pub fn buffered_request_ids() -> Vec<String> {
    let mut ids: Vec<String> = FAILED_TELEMETRY_BUFFER
        .lock()
        .map(|buffer| buffer.iter().map(|item| item.request_id.clone()).collect())
        .unwrap_or_default();
    ids.sort();
    ids.dedup();
    ids
}

#[cfg(test)]
#[path = "telemetry_buffer_tests.rs"]
mod telemetry_buffer_tests;
