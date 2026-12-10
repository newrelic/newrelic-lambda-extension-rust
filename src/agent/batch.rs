// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Agent payload batching logic
//!
//! This module handles batching of agent payloads for efficient sending to New Relic.
//! Batching strategy: hold payloads paired with a `platform.report` until 3+ have
//! accumulated, then send (also flushed at shutdown and periodic 5-minute cleanup).
//! `NEW_RELIC_BLOCKING_AGENT_PAYLOAD` bypasses the 3+ threshold — see
//! `event_loop::maybe_spawn_batch_send` — so a low-invocation-frequency function still
//! gets its telemetry out within the invocation rather than waiting on the threshold.
//!
//! Global state:
//! - `AGENT_BATCH_BUFFER`: Stores batched agent payloads with optional `platform.report`
//! - `BATCH_META`: Tracks batch metadata (count, oldest timestamp)

use dashmap::DashMap;
use once_cell::sync::Lazy;
use std::sync::{Arc, Mutex};
use tracing::{debug, error, info, warn};

use crate::{config::ExtensionConfig, newrelic::client::NewRelicClient, EXTENSION_VERSION};

/// Batched agent payload with optional platform.report line.
///
/// `agent_payload_bytes` holds every payload chunk buffered for this `request_id` — a
/// single invocation can emit more than one agent payload (e.g. multiple explicit
/// harvest/flush calls), and each must survive as its own log event rather than the
/// last one silently overwriting the rest (see `add_to_batch`).
#[derive(Debug, Clone)]
pub struct BatchedAgentPayload {
    pub request_id: String,
    pub agent_payload_bytes: Vec<Arc<Vec<u8>>>,
    pub report_line: Option<String>,
    pub invoked_function_arn: String,
    pub timestamp: chrono::DateTime<chrono::Utc>,
}

/// Batch metadata for tracking thresholds
#[derive(Debug)]
pub struct BatchMetadata {
    pub agent_count: usize,
    pub oldest_timestamp: Option<chrono::DateTime<chrono::Utc>>,
}

/// Global batch buffer for agent payloads with optional report lines (warm starts only)
pub static AGENT_BATCH_BUFFER: Lazy<Arc<DashMap<String, BatchedAgentPayload>>> =
    Lazy::new(|| Arc::new(DashMap::new()));

/// Global batch metadata for tracking thresholds
pub static BATCH_META: Lazy<Arc<Mutex<BatchMetadata>>> = Lazy::new(|| {
    Arc::new(Mutex::new(BatchMetadata {
        agent_count: 0,
        oldest_timestamp: None,
    }))
});

/// Add an agent payload to the batch buffer, keyed by `request_id`.
///
/// A second (or third...) call for the same `request_id` (e.g. a single invocation
/// that flushed more than one agent payload) APPENDS to that entry's
/// `agent_payload_bytes` instead of replacing it — a plain `DashMap::insert` on the
/// same key would silently keep only the last payload and drop the rest. `report_line`
/// is updated only when a new one is actually supplied, so a later payload-only call
/// can't erase a report an earlier call already attached.
pub fn add_to_batch(
    request_id: String,
    agent_bytes: Vec<u8>,
    report_line: Option<String>,
    arn: String,
) {
    insert_into_batch(
        request_id,
        Arc::new(agent_bytes),
        report_line,
        arn,
        chrono::Utc::now(),
    );
}

/// Shared by `add_to_batch` and the re-queue of unsent chunks. A re-queued payload keeps its original
/// `timestamp`, so the 5-minute cleanup still ages it out when New Relic stays unreachable.
fn insert_into_batch(
    request_id: String,
    agent_bytes: Arc<Vec<u8>>,
    report_line: Option<String>,
    arn: String,
    timestamp: chrono::DateTime<chrono::Utc>,
) {
    let is_new_key = if let Some(mut existing) = AGENT_BATCH_BUFFER.get_mut(&request_id) {
        existing.agent_payload_bytes.push(agent_bytes);
        if report_line.is_some() {
            existing.report_line = report_line;
        }
        existing.timestamp = existing.timestamp.min(timestamp);
        false
    } else {
        AGENT_BATCH_BUFFER.insert(
            request_id.clone(),
            BatchedAgentPayload {
                request_id,
                agent_payload_bytes: vec![agent_bytes],
                report_line,
                invoked_function_arn: arn,
                timestamp,
            },
        );
        true
    };

    if let Ok(mut meta) = BATCH_META.lock() {
        if is_new_key {
            meta.agent_count = AGENT_BATCH_BUFFER.len();
            if meta.oldest_timestamp.is_none() {
                meta.oldest_timestamp = Some(timestamp);
            }
        }
        debug!(
            "Added agent payload to batch (requests buffered: {})",
            meta.agent_count
        );
    }
}

/// Check if batch threshold is reached (3+ payloads WITH report lines)
/// Only sends payloads with report lines when threshold is hit
pub fn should_send_batch_by_threshold() -> bool {
    let count_with_reports = AGENT_BATCH_BUFFER
        .iter()
        .filter(|entry| entry.value().report_line.is_some())
        .count();

    if count_with_reports >= 3 {
        debug!(
            "Batch threshold reached: {} agent payloads with report lines",
            count_with_reports
        );
        return true;
    }

    false
}

/// Get all batched payloads and clear the buffer.
/// Entries are removed one by one, so a payload added while this runs stays in the buffer for the next call.
pub fn get_and_clear_batch() -> Vec<BatchedAgentPayload> {
    let keys: Vec<String> = AGENT_BATCH_BUFFER
        .iter()
        .map(|entry| entry.key().clone())
        .collect();
    let items: Vec<BatchedAgentPayload> = keys
        .into_iter()
        .filter_map(|key| AGENT_BATCH_BUFFER.remove(&key).map(|(_, item)| item))
        .collect();

    if let Ok(mut meta) = BATCH_META.lock() {
        meta.agent_count = 0;
        meta.oldest_timestamp = None;
    }

    items
}

/// Get only batched payloads WITH report lines WITHOUT removing them from buffer
/// Used before sending to prevent data loss if send fails
pub fn get_batch_with_reports_only() -> Vec<BatchedAgentPayload> {
    let items_with_reports: Vec<BatchedAgentPayload> = AGENT_BATCH_BUFFER
        .iter()
        .filter(|entry| entry.value().report_line.is_some())
        .map(|entry| entry.value().clone())
        .collect();

    items_with_reports
}

/// Remove successfully sent payloads from buffer and update metadata
/// Only call this after successful send to prevent data loss
fn clear_batch_with_reports(items: &[BatchedAgentPayload]) {
    // Remove only items with report lines from buffer
    for item in items {
        AGENT_BATCH_BUFFER.remove(&item.request_id);
    }

    // Update metadata to reflect remaining items
    if let Ok(mut meta) = BATCH_META.lock() {
        let remaining_count = AGENT_BATCH_BUFFER.len();
        meta.agent_count = remaining_count;

        // Update oldest timestamp to the oldest remaining item
        if remaining_count == 0 {
            meta.oldest_timestamp = None;
        } else {
            meta.oldest_timestamp = AGENT_BATCH_BUFFER
                .iter()
                .map(|entry| entry.value().timestamp)
                .min();
        }

        debug!(
            "Removed {} payloads with report lines from batch (remaining in buffer: {})",
            items.len(),
            remaining_count
        );
    }
}

/// Push one log event per buffered agent-payload chunk in `item`, followed by its
/// report-line event (if any). A single `request_id` can carry more than one agent
/// payload (see `add_to_batch`) — this emits an event for each so none are dropped.
fn push_agent_log_events(log_events: &mut Vec<serde_json::Value>, item: &BatchedAgentPayload) {
    for payload_bytes in &item.agent_payload_bytes {
        let agent_str = String::from_utf8_lossy(payload_bytes);
        log_events.push(serde_json::json!({
            "id": &item.request_id,
            "message": &*agent_str,
            "timestamp": item.timestamp.timestamp_millis(),
        }));
    }

    if let Some(ref report) = item.report_line {
        log_events.push(serde_json::json!({
            "id": item.request_id,
            "message": report,
            "timestamp": item.timestamp.timestamp_millis(),
        }));
    }
}

/// Send only batched agent payloads WITH report lines (when threshold is hit)
/// Payloads without report lines remain in buffer for timeout/shutdown sending
/// DATA LOSS PREVENTION: Only removes payloads from buffer AFTER successful send
pub async fn send_batched_payloads_with_reports_only(
    newrelic_client: Arc<NewRelicClient>,
    config: Arc<ExtensionConfig>,
) {
    // Get items WITHOUT removing them from buffer (prevent data loss on send failure)
    let batch_items = get_batch_with_reports_only();

    if batch_items.is_empty() {
        debug!("No batched payloads with report lines to send");
        return;
    }

    debug!(
        "Threshold reached: Sending batch of {} agent payloads WITH report lines (payloads without reports kept in buffer)",
        batch_items.len()
    );

    // Get version info once for appending to all payloads (serverless mode only)
    let version_info = if !config.new_relic.apm_lambda_mode {
        Some(crate::version::VersionInfo::get_or_detect(
            config.new_relic.layer_version.clone(),
        ))
    } else {
        None
    };

    // Pre-allocate capacity: each item needs 2-3 log events (agent + report + optional version)
    let mut log_events = Vec::with_capacity(batch_items.len() * 3);

    for item in &batch_items {
        push_agent_log_events(&mut log_events, item);

        // Append version line in serverless mode (extra log event)
        if let Some(ref version_info) = version_info {
            let version_line = version_info.format_version_line(&item.request_id);
            log_events.push(serde_json::json!({
                "id": item.request_id,
                "message": version_line,
                "timestamp": item.timestamp.timestamp_millis(),
            }));
        }
    }

    let Some(most_recent) = batch_items.last() else {
        return;
    };

    let entry = serde_json::json!({
        "logEvents": log_events,
        "logGroup": format!("/aws/lambda/{}", config.aws.function_name),
        "logStream": "",
        "messageType": "",
        "owner": "",
    });

    let payload = serde_json::json!({
        "context": {
            "function_name": config.aws.function_name,
            "invoked_function_arn": most_recent.invoked_function_arn,
            "log_group_name": format!("/aws/lambda/{}", config.aws.function_name),
            "log_stream_name": format!("newrelic-lambda-extension:{}", EXTENSION_VERSION),
        },
        "entry": entry.to_string(),
    });

    // Use to_string() for final serialization (send_agent_payload expects &str)
    let payload_json = payload.to_string();

    // Send to New Relic with retries
    match newrelic_client
        .send_agent_payload(&config, &payload_json)
        .await
    {
        Ok(_) => {
            info!(
                "Successfully sent batch of {} payloads with report lines",
                batch_items.len()
            );
            // Only remove from buffer AFTER successful send (prevent data loss)
            clear_batch_with_reports(&batch_items);
        }
        Err(e) => {
            warn!(
                "Failed to send batched payloads with reports after all retries: {} - Keeping {} payloads in buffer for next attempt",
                e,
                batch_items.len()
            );
            // Items remain in buffer - will be retried on next batch send or at shutdown
        }
    }
}

/// Send all pending payloads with 1MB chunking: at shutdown, and at the start of an invocation when no `platform.report` can pair with them.
/// Collects from: AGENT_BATCH_BUFFER, REQUEST_DATA (agent buffers + pending reports)
/// Splits into 1MB chunks while keeping each payload + report together
pub async fn send_all_pending_payloads(
    newrelic_client: Arc<NewRelicClient>,
    config: Arc<ExtensionConfig>,
    log_processor: Option<&Arc<crate::logs::processor::LogProcessor>>,
) {
    use crate::request::{get_request_context, remove_pending_report, REQUEST_DATA};

    debug!("Pending payloads: Collecting all pending telemetry payloads");

    let mut all_payloads: Vec<BatchedAgentPayload> = Vec::new();

    // 1. Collect from AGENT_BATCH_BUFFER (already batched payloads)
    let batched_items = get_and_clear_batch();
    debug!(
        "Pending payloads: Found {} payloads in batch buffer",
        batched_items.len()
    );
    all_payloads.extend(batched_items);

    // 2. Collect from REQUEST_DATA (late/unbatched payloads)
    let all_buffer_requests: Vec<String> = REQUEST_DATA
        .iter()
        .map(|entry| entry.key().clone())
        .collect();

    for request_id in all_buffer_requests {
        if let Some(buffer) = crate::request::get_agent_buffer(&request_id) {
            let payloads = if let Ok(mut buf) = buffer.lock() {
                std::mem::take(&mut *buf)
            } else {
                Vec::new()
            };

            if !payloads.is_empty() {
                debug!(
                    "Pending payloads: Found {} unbatched payload(s) for request: {}",
                    payloads.len(),
                    request_id
                );

                // Get report line if available
                let report_line = remove_pending_report(&request_id);

                // Get context — cascade: per-request context → global registration ARN
                let arn = get_request_context(&request_id)
                    .and_then(|ctx_entry| {
                        ctx_entry
                            .lock()
                            .ok()
                            .map(|ctx| ctx.invoked_function_arn.clone())
                            .filter(|arn| !arn.is_empty())
                    })
                    .unwrap_or_else(crate::get_global_fallback_arn);

                for payload_bytes in payloads {
                    all_payloads.push(BatchedAgentPayload {
                        request_id: request_id.clone(),
                        agent_payload_bytes: vec![Arc::new(payload_bytes)],
                        report_line: report_line.clone(),
                        invoked_function_arn: arn.clone(),
                        timestamp: chrono::Utc::now(),
                    });
                }
            }
        }
    }

    if all_payloads.is_empty() {
        debug!("Pending payloads: No pending payloads to send");
        return;
    }

    debug!(
        "Pending payloads: Total {} payload(s) to send",
        all_payloads.len()
    );

    // Last chance to stamp trace.id: a request whose payload never paired before
    // shutdown still has logs held in pending_logs. Extract its trace here so those
    // logs are stamped + flushed (by flush_pending_logs_unstamped after this) rather
    // than shipped untagged. Read-only on the payload; no effect on the send below.
    if let Some(lp) = log_processor {
        if config.new_relic.collect_trace_id {
            for item in &all_payloads {
                for payload_bytes in &item.agent_payload_bytes {
                    if let Ok(Some(trace_id)) =
                        crate::trace::extract_trace_id_from_payload(payload_bytes)
                    {
                        let _ = lp.on_trace_id_extracted(&item.request_id, &trace_id).await;
                        break; // one trace.id per request is enough
                    }
                }
            }
        }
    }

    // 3. Split into 1MB chunks while keeping each payload + report together
    const MAX_CHUNK_SIZE: usize = 1_000_000; // 1MB

    let chunks = split_into_chunks(all_payloads, MAX_CHUNK_SIZE, &config);

    debug!("Pending payloads: Sending {} chunk(s)", chunks.len());

    // 4. Send each chunk
    for (idx, chunk_items) in chunks.into_iter().enumerate() {
        debug!(
            "Pending payloads: Sending chunk {} with {} payload(s)",
            idx + 1,
            chunk_items.len()
        );

        // Pre-allocate capacity: each item needs 1-2 log events (agent + optional report)
        let mut log_events = Vec::with_capacity(chunk_items.len() * 2);

        for item in &chunk_items {
            push_agent_log_events(&mut log_events, item);
        }

        let Some(most_recent) = chunk_items.last() else {
            continue;
        };

        let entry = serde_json::json!({
            "logEvents": log_events,
            "logGroup": format!("/aws/lambda/{}", config.aws.function_name),
            "logStream": format!("newrelic-lambda-extension:{}", EXTENSION_VERSION),
            "messageType": "",
            "owner": "",
        });

        let payload = serde_json::json!({
            "context": {
                "function_name": config.aws.function_name,
                "invoked_function_arn": most_recent.invoked_function_arn,
                "log_group_name": format!("/aws/lambda/{}", config.aws.function_name),
                "log_stream_name": format!("newrelic-lambda-extension:{}", EXTENSION_VERSION),
            },
            "entry": entry.to_string(),
        });

        let payload_json = payload.to_string();

        if let Err(e) = newrelic_client
            .send_agent_payload(&config, &payload_json)
            .await
        {
            error!("Pending payloads: Failed to send chunk {}: {}", idx + 1, e);
            requeue_chunk(chunk_items);
        } else {
            info!(
                "Pending payloads: Successfully sent chunk {} with {} payload(s)",
                idx + 1,
                chunk_items.len()
            );
        }
    }

    info!("Pending payloads: Completed sending all pending payloads");
}

/// Put a chunk that could not be sent back in the batch buffer so the next sweep retries it.
fn requeue_chunk(chunk_items: Vec<BatchedAgentPayload>) {
    for item in chunk_items {
        for payload_bytes in item.agent_payload_bytes {
            insert_into_batch(
                item.request_id.clone(),
                payload_bytes,
                item.report_line.clone(),
                item.invoked_function_arn.clone(),
                item.timestamp,
            );
        }
    }
}

/// Split payloads into chunks of max_size, keeping each payload + report together
pub(crate) fn split_into_chunks(
    payloads: Vec<BatchedAgentPayload>,
    max_size: usize,
    config: &Arc<ExtensionConfig>,
) -> Vec<Vec<BatchedAgentPayload>> {
    let mut chunks: Vec<Vec<BatchedAgentPayload>> = Vec::new();
    let mut current_chunk: Vec<BatchedAgentPayload> = Vec::new();
    let mut current_size: usize = 0;

    // Base overhead for the JSON structure (approximate)
    let base_overhead = estimate_base_overhead(config);

    for payload_item in payloads {
        // Estimate size of this item (agent payload + optional report + JSON overhead)
        let item_size = estimate_item_size(&payload_item);

        // Check if adding this item would exceed max_size
        if current_size + item_size + base_overhead > max_size && !current_chunk.is_empty() {
            // Start a new chunk
            debug!(
                "Splitting chunk at {} bytes with {} items",
                current_size,
                current_chunk.len()
            );
            chunks.push(current_chunk);
            current_chunk = Vec::new();
            current_size = 0;
        }

        // Add item to current chunk
        current_chunk.push(payload_item);
        current_size += item_size;
    }

    // Add the last chunk if not empty
    if !current_chunk.is_empty() {
        chunks.push(current_chunk);
    }

    chunks
}

/// Estimate the size of a single batched payload item
pub(crate) fn estimate_item_size(item: &BatchedAgentPayload) -> usize {
    let mut size = 0;

    // Agent payload bytes + JSON overhead (~150 bytes per event for structure +
    // metadata) for each buffered chunk — a request_id can carry more than one.
    for payload_bytes in &item.agent_payload_bytes {
        size += payload_bytes.len();
        size += 150;
    }

    // Report line size (if present) + its own log event overhead
    if let Some(ref report) = item.report_line {
        size += report.len();
        size += 150;
    }

    size
}

/// Estimate the base overhead of the JSON structure
pub(crate) fn estimate_base_overhead(config: &Arc<ExtensionConfig>) -> usize {
    // Rough estimate: context object + entry wrapper + logEvents array
    let function_name_len = config.aws.function_name.len();
    let base = 500 + (function_name_len * 3); // Function name appears in multiple places
    base
}

/// Cleanup old entries from AGENT_BATCH_BUFFER by sending them to New Relic first
/// Finds entries older than 5 minutes, sends them (even without report lines), then removes them
pub async fn cleanup_old_batch_entries(
    newrelic_client: Arc<NewRelicClient>,
    config: Arc<ExtensionConfig>,
) {
    let now = chrono::Utc::now();
    let threshold = chrono::Duration::minutes(5);

    // Collect old entries that need to be sent
    let old_entries: Vec<BatchedAgentPayload> = AGENT_BATCH_BUFFER
        .iter()
        .filter(|entry| now.signed_duration_since(entry.value().timestamp) >= threshold)
        .map(|entry| entry.value().clone())
        .collect();

    if old_entries.is_empty() {
        return;
    }

    debug!(
        "Periodic cleanup: Found {} old batch entries to send and remove",
        old_entries.len()
    );

    // Send the old entries to New Relic (even without report lines - don't lose telemetry!)
    // Pre-allocate capacity: each item needs 1-2 log events (agent + optional report)
    let mut log_events = Vec::with_capacity(old_entries.len() * 2);

    for item in &old_entries {
        push_agent_log_events(&mut log_events, item);
    }

    let Some(most_recent) = old_entries.last() else {
        return;
    };

    let entry = serde_json::json!({
        "logEvents": log_events,
        "logGroup": format!("/aws/lambda/{}", config.aws.function_name),
        "logStream": format!("newrelic-lambda-extension:{}", EXTENSION_VERSION),
        "messageType": "",
        "owner": "",
    });

    let payload = serde_json::json!({
        "context": {
            "function_name": config.aws.function_name,
            "invoked_function_arn": most_recent.invoked_function_arn,
            "log_group_name": format!("/aws/lambda/{}", config.aws.function_name),
            "log_stream_name": format!("newrelic-lambda-extension:{}", EXTENSION_VERSION),
        },
        "entry": entry.to_string(),
    });

    let payload_json = payload.to_string();

    // Send to New Relic before removing
    if let Err(e) = newrelic_client
        .send_agent_payload(&config, &payload_json)
        .await
    {
        error!("Periodic cleanup: Failed to send old batch entries: {}", e);
    } else {
        info!(
            "Periodic cleanup: Successfully sent {} old batch entries",
            old_entries.len()
        );
    }

    // Now remove the old entries from buffer
    for item in &old_entries {
        AGENT_BATCH_BUFFER.remove(&item.request_id);
    }

    // Update metadata
    if let Ok(mut meta) = BATCH_META.lock() {
        let final_count = AGENT_BATCH_BUFFER.len();
        meta.agent_count = final_count;
        meta.oldest_timestamp = if final_count == 0 {
            None
        } else {
            AGENT_BATCH_BUFFER
                .iter()
                .map(|entry| entry.value().timestamp)
                .min()
        };
        debug!(
            "Periodic cleanup: Removed {} old entries (remaining in buffer: {})",
            old_entries.len(),
            final_count
        );
    }
}
