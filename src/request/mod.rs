// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Request processing module
//!
//! Handles per-request data collection and routing for Lambda executions.
//! Uses CURRENT_ACTIVE_REQUEST_ID (2.4.1 approach) for agent payload routing.
//! Each request gets isolated processors with their own InvocationContext.

use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use once_cell::sync::Lazy;
use dashmap::DashMap;
use tokio::sync::Notify;
use tracing::{debug, error, info, warn};

use crate::{
    context::InvocationContext,
    platform::processor::PlatformProcessor,
    config::ExtensionConfig,
    config::deployment::DeploymentContext,
    newrelic::client::NewRelicClient,
    agent::payload::send_agent_payload_to_newrelic,
};

#[derive(Debug)]
pub struct RequestProcessingState {
    pub context: Arc<Mutex<InvocationContext>>,
    /// Per-request log processor - used internally by PlatformProcessor and kept alive for request lifetime
    #[allow(dead_code)]
    pub log_processor: Arc<crate::logs::processor::LogProcessor>,
    pub platform_processor: Arc<PlatformProcessor>,
    pub agent_buffer: Arc<Mutex<Vec<Vec<u8>>>>,
}

#[derive(Debug, Clone)]
pub struct ProcessorFactory {
    pub newrelic_client: Arc<NewRelicClient>,
    pub config: Arc<ExtensionConfig>,
    pub apm_app: crate::apm::SharedApmApp,
}

impl ProcessorFactory {
    pub fn new(
        newrelic_client: Arc<NewRelicClient>,
        config: Arc<ExtensionConfig>,
        apm_app: crate::apm::SharedApmApp,
    ) -> Self {
        Self {
            newrelic_client,
            config,
            apm_app,
        }
    }

    pub fn create_log_processor(
        &self,
        request_context: Arc<Mutex<InvocationContext>>,
    ) -> Arc<crate::logs::processor::LogProcessor> {
        Arc::new(crate::logs::processor::LogProcessor::new(
            Arc::clone(&self.newrelic_client),
            Arc::clone(&self.config),
            request_context,
            Some(Arc::clone(&self.apm_app)),
        ))
    }

    pub fn create_platform_processor(
        &self,
        request_context: Arc<Mutex<InvocationContext>>,
        log_processor: Arc<crate::logs::processor::LogProcessor>,
    ) -> Arc<PlatformProcessor> {
        Arc::new(PlatformProcessor::new(
            Arc::clone(&self.newrelic_client),
            Arc::clone(&self.config),
            request_context,
            log_processor,
        ))
    }
}

/// Per-request processing state stored in REQUEST_PROCESSORS (inserted by event_loop).
pub static REQUEST_PROCESSORS: Lazy<Arc<DashMap<String, RequestProcessingState>>> =
    Lazy::new(|| Arc::new(DashMap::new()));

/// Consolidated per-request data — replaces 5 separate DashMaps
/// (context, agent_buffer, pending_report, creation_invocation).
///
/// All fields are accessed via accessor functions below to maintain a clean API.
#[derive(Debug)]
pub struct RequestData {
    pub context: Arc<Mutex<InvocationContext>>,
    pub agent_buffer: Arc<Mutex<Vec<Vec<u8>>>>,
    pub pending_report: Option<String>,
    pub creation_invocation: u64,
    /// Fired by the telemetry listener when platform.runtimeDone arrives for this request.
    /// Awaited in event_loop::process_request_concurrently before the end-of-invocation flush
    /// so logs emitted late in the invocation are captured.
    pub runtime_done_notify: Arc<Notify>,
    /// Wall-clock timestamp (epoch ms) of this request's `platform.runtimeDone`, or `0`
    /// (sentinel) if it hasn't fired yet. Set alongside `runtime_done_notify.notify_one()`
    /// by `record_runtime_done` — unlike the `Notify`, this persists after the original
    /// waiter (if any) has already resolved, so a *later* invocation picking this
    /// request's payload up as "late" can compute exactly how late, not just that it
    /// was late.
    pub runtime_done_at_ms: Arc<AtomicI64>,
    /// Immediate-send task handles spawned for this request under
    /// `NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH` — one per agent payload chunk, sent
    /// independently the instant it's received by
    /// `route_payload_to_request_buffer()`. Drained and awaited by
    /// `event_loop::process_request_concurrently` before the invocation ends, so a send
    /// can't be frozen mid-flight by the sandbox.
    pub pending_send_handles: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    /// Cached ARN for this request. Avoids locking `context` just to read the ARN
    /// on hot paths like cleanup_old_request_buffers and drain_late_paired_payloads.
    pub invoked_function_arn: String,
}

/// Signalled whenever an agent payload is pushed into a request buffer, so
/// `event_loop::wait_for_agent_payload` need not poll the buffer lock.
pub static AGENT_PAYLOAD_NOTIFY: Lazy<Notify> = Lazy::new(Notify::new);

pub static REQUEST_DATA: Lazy<Arc<DashMap<String, RequestData>>> =
    Lazy::new(|| Arc::new(DashMap::new()));

// ---------------------------------------------------------------------------
// Accessor functions — backward-compatible API for external modules
// ---------------------------------------------------------------------------

/// Get the invocation context for a request.
pub fn get_request_context(request_id: &str) -> Option<Arc<Mutex<InvocationContext>>> {
    REQUEST_DATA.get(request_id).map(|entry| entry.context.clone())
}

/// Get the agent payload buffer for a request.
pub fn get_agent_buffer(request_id: &str) -> Option<Arc<Mutex<Vec<Vec<u8>>>>> {
    REQUEST_DATA.get(request_id).map(|entry| entry.agent_buffer.clone())
}

/// Get the pending platform.report for a request.
pub fn get_pending_report(request_id: &str) -> Option<String> {
    REQUEST_DATA.get(request_id).and_then(|entry| entry.pending_report.clone())
}

/// Set the pending platform.report for a request.
pub fn set_pending_report(request_id: &str, report: String) {
    if let Some(mut entry) = REQUEST_DATA.get_mut(request_id) {
        entry.pending_report = Some(report);
    }
}

/// Remove and return the pending platform.report for a request.
pub fn remove_pending_report(request_id: &str) -> Option<String> {
    REQUEST_DATA.get_mut(request_id).and_then(|mut entry| entry.pending_report.take())
}

/// Get the runtime-done notify and timestamp for a request, from one lookup so both belong to the
/// same entry. The event loop holds them across its wait: the entry can be removed or recreated
/// while it waits, and these handles still report what happened to the entry it waited on.
/// Returns None if the request is not registered.
pub fn get_runtime_done_signal(request_id: &str) -> Option<(Arc<Notify>, Arc<AtomicI64>)> {
    REQUEST_DATA
        .get(request_id)
        .map(|entry| (entry.runtime_done_notify.clone(), entry.runtime_done_at_ms.clone()))
}

/// Push an immediate-send task handle for a request under
/// `NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH` (see `pending_send_handles`). A no-op if the
/// request is unregistered.
pub fn push_pending_send_handle(request_id: &str, handle: tokio::task::JoinHandle<()>) {
    if let Some(entry) = REQUEST_DATA.get(request_id) {
        if let Ok(mut handles) = entry.pending_send_handles.lock() {
            handles.push(handle);
        }
    }
}

/// Drain and return every pending immediate-send handle for a request. Called by
/// `event_loop::process_request_concurrently` before the invocation ends so it can
/// await them (bounded by the invocation's remaining deadline).
pub fn take_pending_send_handles(request_id: &str) -> Vec<tokio::task::JoinHandle<()>> {
    REQUEST_DATA
        .get(request_id)
        .and_then(|entry| entry.pending_send_handles.lock().ok().map(|mut h| std::mem::take(&mut *h)))
        .unwrap_or_default()
}

/// Drain and await **every** pending immediate-send handle across **all** requests —
/// not just one. `take_pending_send_handles` alone only covers the common case (a
/// payload sent during its own invocation, awaited by that invocation's
/// `process_request_concurrently`); it misses a payload that arrives *after* its
/// owning invocation's `process_request_concurrently` has already returned (e.g. an
/// agent flushing telemetry just after the handler returns, racing the final flush).
/// That send is still spawned and its handle still lands in `pending_send_handles`,
/// but nothing would otherwise come back to await it — call this at `SHUTDOWN`,
/// wrapped in the same bounded timeout as the rest of the shutdown sequence, so a
/// send in flight when the sandbox is torn down is waited for rather than silently
/// abandoned.
pub async fn drain_and_await_all_pending_send_handles() {
    let request_ids: Vec<String> = REQUEST_DATA.iter().map(|entry| entry.key().clone()).collect();

    let mut handles = Vec::new();
    for request_id in request_ids {
        handles.extend(take_pending_send_handles(&request_id));
    }

    if handles.is_empty() {
        return;
    }

    debug!(
        "Shutdown: awaiting {} outstanding immediate-send task(s)",
        handles.len()
    );
    for handle in handles {
        if let Err(e) = handle.await {
            error!("Immediate agent-payload send task panicked during shutdown: {}", e);
        }
    }
}

/// Get the number of entries in REQUEST_DATA (used for debug logging).
pub fn request_data_len() -> usize {
    REQUEST_DATA.len()
}

/// Global invocation counter — incremented on each Lambda INVOKE event.
/// Used to compute how many invocations a request buffer has survived without being processed.
static GLOBAL_INVOCATION_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Increment the global invocation counter and return the new value.
/// Called from the event loop on each INVOKE event.
pub fn increment_invocation_counter() -> u64 {
    GLOBAL_INVOCATION_COUNTER.fetch_add(1, Ordering::Relaxed) + 1
}

/// Get the current invocation counter value.
pub fn current_invocation_count() -> u64 {
    GLOBAL_INVOCATION_COUNTER.load(Ordering::Relaxed)
}

/// Reset the global invocation counter (for testing only).
#[cfg(test)]
pub fn reset_invocation_counter() {
    GLOBAL_INVOCATION_COUNTER.store(0, Ordering::Relaxed);
}

/// Agent payloads lack request_id - route to currently active request
/// This tracks which request is actively processing to route agent payloads correctly
pub static CURRENT_ACTIVE_REQUEST_ID: Lazy<Arc<std::sync::Mutex<Option<String>>>> =
    Lazy::new(|| Arc::new(std::sync::Mutex::new(None)));

/// Telemetry-based request_id tracking - updated from platform.start events
/// This is the SOURCE OF TRUTH for stamping function/extension logs with request_id.
///
/// WHY: The event loop updates CURRENT_ACTIVE_REQUEST_ID immediately when GET /next returns,
/// but the telemetry API delivers function logs asynchronously. Late logs from request_A
/// can arrive AFTER the event loop has moved to request_B. Using the event loop's context
/// would stamp them with B's request_id (WRONG).
///
/// platform.start always arrives BEFORE function logs for that request in the telemetry stream,
/// so tracking request_id from platform.start gives us the correct association.
pub static TELEMETRY_CURRENT_REQUEST_ID: Lazy<Arc<std::sync::Mutex<Option<String>>>> =
    Lazy::new(|| Arc::new(std::sync::Mutex::new(None)));

/// Buffer for orphaned agent payloads that arrive before any request is created.
/// Drained into the first request's buffer in create_request_processing_state().
/// In normal Lambda operation: at most 1 payload (cold start edge case only).
pub static ORPHANED_PAYLOADS: Lazy<Arc<std::sync::Mutex<Vec<Vec<u8>>>>> =
    Lazy::new(|| Arc::new(std::sync::Mutex::new(Vec::new())));

/// Request IDs for which platform.runtimeDone fired before their RequestData existed,
/// mapped to the epoch-ms timestamp it fired at.
///
/// Race: on very fast functions (< 50 ms), runtimeDone can arrive at the telemetry
/// listener while the event loop is still constructing the per-request state.
/// The REQUEST_DATA lookup returns None → notify_one() is skipped → the Notify
/// created later by create_request_processing_state() is never signalled → the
/// wait_for_runtime_done_with_grace call sleeps until the full Lambda deadline.
///
/// Fix: record the pre-fired request_id (+ timestamp) here; create_request_processing_state()
/// checks this map and calls notify_one() immediately on the fresh Notify, carrying the
/// timestamp forward onto runtime_done_at_ms rather than losing it.
pub static PREFIRED_RUNTIME_DONE: Lazy<DashMap<String, i64>> =
    Lazy::new(DashMap::new);

/// Record that `platform.runtimeDone` fired for `request_id`, whether or not its
/// `RequestData` exists yet. The single call site for both: the telemetry listener
/// calls this instead of separately checking `REQUEST_DATA` +
/// `record_prefired_runtime_done`, so the timestamp is never recorded in one path but
/// not the other.
pub fn record_runtime_done(request_id: &str) {
    let now_ms = chrono::Utc::now().timestamp_millis();
    if let Some(entry) = REQUEST_DATA.get(request_id) {
        entry.runtime_done_at_ms.store(now_ms, Ordering::Relaxed);
        entry.runtime_done_notify.notify_one();
    } else {
        PREFIRED_RUNTIME_DONE.insert(request_id.to_string(), now_ms);
    }
}

/// `metrics.durationMs` of each request's `platform.runtimeDone` event: how long the
/// runtime ran, as measured by Lambda. Unlike our arrival-time clock it does not include
/// the Telemetry API's delivery lag (up to its `timeoutMs`), so it can tell a 3 ms
/// invocation from a 25 ms one.
static RUNTIME_DONE_DURATION_MS: Lazy<DashMap<String, f64>> = Lazy::new(DashMap::new);

/// Like `record_runtime_done`, also keeping the event's own duration when it has one.
/// The duration is stored first so whoever the notify wakes can already read it.
pub fn record_runtime_done_with_duration(request_id: &str, duration_ms: Option<f64>) {
    if let Some(duration_ms) = duration_ms {
        RUNTIME_DONE_DURATION_MS.insert(request_id.to_string(), duration_ms);
    }
    record_runtime_done(request_id);
}

/// `status` of each request's `platform.runtimeDone` event (`success`, `failure`, `error`,
/// `timeout`). Kept only to tell whether a short invoke ended in error.
static RUNTIME_DONE_STATUS: Lazy<DashMap<String, String>> = Lazy::new(DashMap::new);

/// Store `runtimeDone`'s status. Call before `record_runtime_done_with_duration` so whoever
/// that wakes can already read it.
pub fn record_runtime_done_status(request_id: &str, status: Option<&str>) {
    if let Some(status) = status {
        RUNTIME_DONE_STATUS.insert(request_id.to_string(), status.to_string());
    }
}

/// Whether `runtimeDone` reported anything but success for `request_id`.
pub fn runtime_done_failed(request_id: &str) -> bool {
    RUNTIME_DONE_STATUS
        .get(request_id)
        .is_some_and(|s| !s.eq_ignore_ascii_case("success"))
}

/// The runtime duration Lambda reported for `request_id`, if `runtimeDone` has arrived
/// and carried one.
pub fn get_runtime_done_duration_ms(request_id: &str) -> Option<f64> {
    RUNTIME_DONE_DURATION_MS.get(request_id).map(|d| *d)
}

/// Process-wide degraded-mode flag, set at start-up when no Telemetry API listener or subscription could be
/// established. It is only ever switched on, and before request tasks run, so `Relaxed` is enough.
static TELEMETRY_API_UNAVAILABLE: AtomicBool = AtomicBool::new(false);

#[cfg(test)]
pub(crate) fn set_telemetry_api_unavailable(unavailable: bool) {
    TELEMETRY_API_UNAVAILABLE.store(unavailable, Ordering::Relaxed);
}

pub(crate) fn telemetry_api_unavailable() -> bool {
    TELEMETRY_API_UNAVAILABLE.load(Ordering::Relaxed)
}

/// `platform.runtimeDone` reaches us only through the Telemetry API.
pub(crate) fn runtime_done_expected() -> bool {
    !telemetry_api_unavailable()
}

/// Standard mode holds a payload until its `platform.report` arrives, which only the Telemetry API delivers.
pub(crate) fn payloads_wait_for_reports() -> bool {
    !telemetry_api_unavailable()
}

/// Without `runtimeDone` we do not wait for the handler, so its payload may still be on its way when the
/// previous request is swept. Not on LMI: it has no invocation-count cleanup, so a kept entry would never go.
pub(crate) fn late_payload_expected(deployment: DeploymentContext) -> bool {
    telemetry_api_unavailable() && !deployment.is_lmi()
}

/// Degraded mode: no logs or platform data, agent payloads are still sent.
pub(crate) fn degrade_telemetry_api(reason: impl std::fmt::Display) {
    error!("Telemetry API unavailable: {reason}. Logs and platform data will not be sent; agent payloads will still be sent.");
    TELEMETRY_API_UNAVAILABLE.store(true, Ordering::Relaxed);
}

#[cfg(test)]
pub(crate) struct TelemetryUnavailableGuard;

#[cfg(test)]
impl TelemetryUnavailableGuard {
    pub(crate) fn new() -> Self {
        set_telemetry_api_unavailable(true);
        Self
    }
}

#[cfg(test)]
impl Drop for TelemetryUnavailableGuard {
    fn drop(&mut self) {
        set_telemetry_api_unavailable(false);
    }
}

/// Epoch-ms elapsed since `request_id`'s `platform.runtimeDone`, or `None` if it hasn't
/// fired yet (or the request is unregistered). Used to log exactly how late a deferred
/// agent payload is, instead of just that it was late.
pub fn get_runtime_done_elapsed_ms(request_id: &str) -> Option<i64> {
    let fired_at = REQUEST_DATA
        .get(request_id)
        .map(|entry| entry.runtime_done_at_ms.load(Ordering::Relaxed))?;
    if fired_at == 0 {
        return None;
    }
    Some((chrono::Utc::now().timestamp_millis() - fired_at).max(0))
}

/// Extract the per-record request id from a telemetry record body.
///
/// JSON `function`/`extension`/`platform.*` records carry `requestId` (schema
/// >= `2022-12-13`); some runtimes emit `AWSRequestId`. Plain-text log records
/// are a bare string and carry neither — those return `None` and are shipped
/// uncorrelated rather than mis-attributed (LMI concurrency, NR-579360).
pub fn record_request_id(record: &serde_json::Value) -> Option<String> {
    record
        .get("requestId")
        .or_else(|| record.get("AWSRequestId"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// LMI: create a minimal RequestData slot driven by platform.start (no INVOKE in LMI).
/// No-op if a full entry already exists (normal APM mode where INVOKE fires first).
pub fn ensure_lmi_request_slot(request_id: &str) {
    if REQUEST_DATA.contains_key(request_id) {
        return;
    }
    let arn = crate::get_global_fallback_arn();
    let context = Arc::new(Mutex::new(InvocationContext {
        request_id: request_id.to_string(),
        invoked_function_arn: arn.clone(),
        trace_id: None,
    }));
    // Insert before checking PREFIRED_RUNTIME_DONE — same ordering fix as
    // create_request_processing_state (see there for why).
    let entry = REQUEST_DATA.entry(request_id.to_string()).or_insert_with(|| RequestData {
        context,
        agent_buffer: Arc::new(Mutex::new(Vec::new())),
        pending_report: None,
        creation_invocation: current_invocation_count(),
        runtime_done_notify: Arc::new(Notify::new()),
        runtime_done_at_ms: Arc::new(AtomicI64::new(0)),
        invoked_function_arn: arn,
        pending_send_handles: Arc::new(Mutex::new(Vec::new())),
    });
    // Read back from `entry`, not a local variable, in case another concurrent
    // call already won the insert race.
    if let Some((_, ts)) = PREFIRED_RUNTIME_DONE.remove(request_id) {
        entry.runtime_done_at_ms.store(ts, Ordering::Relaxed);
        entry.runtime_done_notify.notify_one();
    }

    // Drain payloads that beat platform.start to the pipe (cold-start race).
    if let Ok(mut orphaned) = ORPHANED_PAYLOADS.lock() {
        if !orphaned.is_empty() {
            let drained: Vec<Vec<u8>> = orphaned.drain(..).collect();
            info!(
                "LMI: draining {} orphaned agent payload(s) into slot for request {}",
                drained.len(),
                request_id
            );
            if let Ok(mut buf) = entry.agent_buffer.lock() {
                buf.extend(drained);
            }
        }
    }
}

pub fn create_request_processing_state(
    request_id: &str,
    invoked_function_arn: &str,
    processor_factory: &Arc<ProcessorFactory>,
) -> RequestProcessingState {
    let context = Arc::new(Mutex::new(InvocationContext {
        request_id: request_id.to_string(),
        invoked_function_arn: invoked_function_arn.to_string(),
        trace_id: None,
    }));

    // Create per-request processors - each request gets isolated processors with their own context
    // This prevents race conditions in concurrent executions
    let log_processor = processor_factory.create_log_processor(context.clone());
    let platform_processor = processor_factory.create_platform_processor(context.clone(), log_processor.clone());

    // The listener can create this request's slot on `platform.start` before the INVOKE is
    // handled, and `platform.runtimeDone` or an agent payload can reach it before then too.
    // Keep that slot (its buffer, its notify and the time runtimeDone fired): replacing it
    // would lose the wake-up, and the extension would wait for the whole deadline.
    let (agent_buffer, runtime_done_notify, runtime_done_at_ms) = match REQUEST_DATA.entry(request_id.to_string()) {
        dashmap::mapref::entry::Entry::Occupied(mut slot) => {
            let existing = slot.get_mut();
            existing.context = context.clone();
            existing.invoked_function_arn = invoked_function_arn.to_string();
            existing.creation_invocation = current_invocation_count();
            (
                existing.agent_buffer.clone(),
                existing.runtime_done_notify.clone(),
                existing.runtime_done_at_ms.clone(),
            )
        }
        dashmap::mapref::entry::Entry::Vacant(vacant) => {
            let created = RequestData {
                context: context.clone(),
                agent_buffer: Arc::new(Mutex::new(Vec::new())),
                pending_report: None,
                creation_invocation: current_invocation_count(),
                runtime_done_notify: Arc::new(Notify::new()),
                runtime_done_at_ms: Arc::new(AtomicI64::new(0)),
                pending_send_handles: Arc::new(Mutex::new(Vec::new())),
                invoked_function_arn: invoked_function_arn.to_string(),
            };
            let parts = (
                created.agent_buffer.clone(),
                created.runtime_done_notify.clone(),
                created.runtime_done_at_ms.clone(),
            );
            // Inserted BEFORE checking PREFIRED_RUNTIME_DONE below, not after: a runtimeDone
            // arriving in between would be missed by both and never signalled.
            vacant.insert(created);
            parts
        }
    };

    // Drain orphaned payloads into this request's buffer
    // Orphaned payloads arrive via named pipe before the first INVOKE event creates a request
    if let Ok(mut orphaned) = ORPHANED_PAYLOADS.lock() {
        if !orphaned.is_empty() {
            let drained: Vec<Vec<u8>> = orphaned.drain(..).collect();
            tracing::info!(
                "Draining {} orphaned agent payload(s) into request buffer for: {}",
                drained.len(),
                request_id
            );
            if let Ok(mut buf) = agent_buffer.lock() {
                buf.extend(drained);
            }
        }
    }

    // If platform.runtimeDone already fired for this request before the entry existed
    // (fast functions where runtimeDone races the event loop setup), fire the notify now so
    // the wait for it doesn't sleep until the deadline — and carry the timestamp it fired at
    // forward onto runtime_done_at_ms rather than losing it.
    if let Some((_, ts)) = PREFIRED_RUNTIME_DONE.remove(request_id) {
        tracing::debug!(
            "runtime.done pre-fire detected for {} (fired at {}) — signalling notify immediately",
            request_id, ts
        );
        runtime_done_at_ms.store(ts, Ordering::Relaxed);
        runtime_done_notify.notify_one();
    }

    let state = RequestProcessingState {
        context: context.clone(),
        log_processor: log_processor.clone(),
        platform_processor,
        agent_buffer: agent_buffer.clone(),
    };

    state
}

pub fn cleanup_request_processing_state(request_id: &str) {
    cleanup_request_processing_state_internal(request_id, false);
}

pub fn cleanup_request_processing_state_internal(request_id: &str, skip_buffer_cleanup: bool) {
    REQUEST_PROCESSORS.remove(request_id);

    if !skip_buffer_cleanup {
        // Full cleanup: remove the entire consolidated entry.
        // Also evict any pre-fired runtimeDone recorded for this request — Lambda can batch
        // telemetry events such that runtimeDone for request N-1 arrives in the same HTTP
        // delivery as request N's events, AFTER N's processing already ran full cleanup.
        // Without this removal the PREFIRED_RUNTIME_DONE entry would never be consumed
        // (create_request_processing_state for a completed request_id is never called again).
        // Release any task still parked in wait_for_runtime_done on this entry's Notify. Once the
        // entry is gone, a late runtimeDone lands in PREFIRED_RUNTIME_DONE and can no longer reach
        // that Notify, so the waiter would otherwise sleep until the function deadline.
        if let Some((_, data)) = REQUEST_DATA.remove(request_id) {
            data.runtime_done_notify.notify_one();
        }
        PREFIRED_RUNTIME_DONE.remove(request_id);
        RUNTIME_DONE_DURATION_MS.remove(request_id);
        RUNTIME_DONE_STATUS.remove(request_id);
    }
    // Partial cleanup (skip_buffer_cleanup=true): keep context/buffer/creation_invocation
    // AND pending_report — do not clear it here. It was already .take()n by
    // remove_pending_report() at the start of the caller's processing, so it's normally
    // None by now; but process_request_concurrently's blocking_agent_payload path can
    // legitimately re-set it mid-function (restoring a report whose payload never showed
    // up within the wait window) so the next invocation or SHUTDOWN can still find it.
    // Unconditionally clearing it here would silently undo that restoration.
}

/// Periodic cleanup of stale request buffers that have survived more than 5 invocations
/// without being processed through the normal send path.
///
/// Stale buffers occur when agent payloads never get matched with platform.report
/// (e.g., missed events, Lambda execution anomalies).
///
/// Unlike the old time-based approach (5 minutes), invocation-count-based cleanup is safe
/// for long-running Lambda functions (up to 15 minutes) — a buffer won't be cleaned up
/// while its invocation is still active.
///
/// **Sends agent payloads to New Relic before removing** to prevent data loss.
pub async fn cleanup_old_request_buffers(
    newrelic_client: Arc<NewRelicClient>,
    config: Arc<ExtensionConfig>,
) {
    let current = current_invocation_count();
    let threshold: u64 = 5;

    let stale_request_ids: Vec<String> = REQUEST_DATA
        .iter()
        .filter(|entry| current.saturating_sub(entry.creation_invocation) >= threshold)
        .map(|entry| entry.key().clone())
        .collect();

    if stale_request_ids.is_empty() {
        return;
    }

    warn!(
        "Periodic cleanup: Found {} stale request buffer(s) (older than {} invocations) — sending before cleanup",
        stale_request_ids.len(),
        threshold
    );

    for request_id in &stale_request_ids {
        // Extract and send any unsent agent payloads before removing
        // Cascade: per-request context → global registration ARN
        let (payloads, arn) = if let Some(entry) = REQUEST_DATA.get(request_id) {
            let payloads: Vec<Vec<u8>> = match entry.agent_buffer.lock() {
                Ok(mut buf) => buf.drain(..).collect(),
                Err(_) => Vec::new(),
            };
            let arn = if !entry.invoked_function_arn.is_empty() {
                entry.invoked_function_arn.clone()
            } else {
                crate::get_global_fallback_arn()
            };
            (payloads, arn)
        } else {
            (Vec::new(), crate::get_global_fallback_arn())
        };

        // A short invoke the extension chose to drop stays dropped: its late payload is discarded.
        let dropped_short = crate::send::short_invoke::get(request_id) == Some(crate::send::short_invoke::ShortOutcome::Dropped);
        if !payloads.is_empty() && !dropped_short {
            if config.new_relic.apm_lambda_mode {
                // APM mode MUST NOT touch the serverless ingest endpoint. Hand any
                // stranded payloads to the APM retry buffer so the per-invoke retry
                // loop (retry_failed_agent_payloads) resends them to the APM
                // collector. Closes an APM->serverless leak edge.
                info!(
                    "Periodic cleanup (APM mode): re-queuing {} stale agent payload(s) for request {} to the APM retry buffer",
                    payloads.len(),
                    request_id
                );
                for payload_bytes in &payloads {
                    crate::event_loop::buffer_failed_agent_payload(payload_bytes, request_id, &arn);
                }
            } else {
                info!(
                    "Periodic cleanup: Sending {} stale agent payload(s) for request {} before removal",
                    payloads.len(),
                    request_id
                );

                for payload_bytes in &payloads {
                    if let Err(e) = send_agent_payload_to_newrelic(
                        payload_bytes,
                        request_id,
                        &arn,
                        &newrelic_client,
                        &config,
                        None,
                    )
                    .await
                    {
                        error!(
                            "Periodic cleanup: Failed to send stale agent payload for {}: {}",
                            request_id, e
                        );
                    }
                }
            }
        }

        // This is the only production call site that removes a REQUEST_DATA entry
        // outright (cleanup_request_processing_state -> skip_buffer_cleanup=false) —
        // drain and await any outstanding NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH send
        // for this request first. Otherwise a send still in flight when this stale
        // entry is evicted would keep running detached, but nothing (not this
        // function, not the SHUTDOWN sweep — which can only await handles still
        // reachable from a live REQUEST_DATA entry) would ever come back to await it.
        for handle in take_pending_send_handles(request_id) {
            if let Err(e) = handle.await {
                error!(
                    "Immediate agent-payload send task panicked during periodic cleanup for {}: {}",
                    request_id, e
                );
            }
        }

        cleanup_request_processing_state(request_id);
    }
}

/// Route an agent payload (which arrives on the named pipe without a request id) into a
/// per-request buffer. **Type-driven on `DeploymentContext`** so Normal Lambda and LMI
/// never share a code path:
///
/// - **Normal** — unchanged 2.4.1 behavior (plus NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH's
///   immediate-send early-return, see `route_payload_to_active_request`): route to the
///   process-global `CURRENT_ACTIVE_REQUEST_ID` (one invocation at a time, so it's
///   correct there).
/// - **LMI** — concurrent invocations share one environment, so the global is racy.
///   Instead, attribute each payload by the `aws.requestId` the agent **embedded inside
///   it** (NR-579361). The LMI path never reads `CURRENT_ACTIVE_REQUEST_ID`, and
///   NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH never applies here — that flag is gated on
///   `!apm_lambda_mode` and LMI always forces APM mode.
pub async fn route_payload_to_request_buffer(payload_bytes: Vec<u8>, deployment: DeploymentContext) {
    match deployment {
        DeploymentContext::Normal { .. } => route_payload_to_active_request(payload_bytes).await,
        DeploymentContext::Lmi => route_payload_by_embedded_request_id(payload_bytes),
    }
}

/// Normal Lambda routing (verbatim 2.4.1 logic, now also carrying
/// NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH's immediate-send early-return): one invocation
/// runs at a time, so the process-global `CURRENT_ACTIVE_REQUEST_ID` correctly names the
/// owning request.
async fn route_payload_to_active_request(payload_bytes: Vec<u8>) {
    use tracing::{debug, error, info, warn};

    let current_request_id = CURRENT_ACTIVE_REQUEST_ID
        .lock()
        .ok()
        .and_then(|guard| guard.clone());

    // Guard against misattribution: a payload that physically lands on the named
    // pipe right at an invocation boundary — after the agent flushed for the
    // PREVIOUS invocation, but after CURRENT_ACTIVE_REQUEST_ID has already been
    // updated to the NEXT one — gets silently routed to the wrong buffer: one
    // invocation's telemetry duplicates under a different (often already-completed)
    // invocation's identity, while the correct invocation records none. Confirmed
    // live against Extension_Python_APM_X86. Cross-check against the aws.requestId
    // the agent embedded in the payload itself (the same self-describing id LMI
    // already routes by — see route_payload_by_embedded_request_id) and correct the
    // target when it disagrees with the global AND names a request we actually have
    // a buffer for (a disagreement against an unknown/not-yet-created request is not
    // actionable — fall back to the global in that case, same as before).
    let embedded_request_id = crate::apm::payload_parser::extract_request_id_from_payload_bytes(&payload_bytes);
    let current_request_id = match (&current_request_id, &embedded_request_id) {
        (Some(active), Some(embedded)) if active != embedded && REQUEST_DATA.contains_key(embedded) => {
            warn!(
                "Agent payload's embedded request_id ({}) disagrees with the active request ({}) — routing to the embedded id to avoid misattributing it",
                embedded, active
            );
            Some(embedded.clone())
        }
        _ => current_request_id,
    };

    // Read once; used below both for the immediate-send decision and for trace
    // extraction. None only in the brief startup window before main.rs populates it.
    let send_context = crate::event_loop::SERVERLESS_SEND_CONTEXT.get();

    if let Some(request_id) = current_request_id {
        // Extract trace.id the instant we have the payload bytes in hand — regardless
        // of mode, and regardless of whether it's about to be sent immediately or
        // buffered below. Held function/extension logs waiting for a trace.id
        // shouldn't sit around any longer than necessary just because pairing with
        // platform.report (or, under NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH, nothing at
        // all) hasn't happened yet. Safe to call unconditionally: on_trace_id_extracted
        // drains pending_logs once, so the later extraction call sites
        // (process_request_concurrently, telemetry::listener's platform.report
        // handler, process_apm_request's Flow 1) become harmless no-ops for this
        // payload if it already ran here.
        if let Some((_, config, log_processor)) = send_context {
            if config.new_relic.collect_trace_id {
                crate::event_loop::extract_and_coordinate_trace_id(
                    &payload_bytes,
                    &request_id,
                    config,
                    log_processor,
                )
                .await;
            }
        }

        // NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH (serverless mode only — gated on
        // !apm_lambda_mode): send immediately instead of buffering to pair with
        // platform.report.
        if let Some((newrelic_client, config, _)) = send_context {
            if config.new_relic.synchronous_flush && !config.new_relic.apm_lambda_mode {
                spawn_immediate_agent_payload_send(
                    &request_id,
                    payload_bytes,
                    newrelic_client.clone(),
                    config.clone(),
                );
                return;
            }
        }

        // Route to active request buffer
        if let Some(entry) = REQUEST_DATA.get(&request_id) {
            match entry.agent_buffer.lock() {
                Ok(mut buffer) => {
                    buffer.push(payload_bytes);
                    AGENT_PAYLOAD_NOTIFY.notify_waiters();
                    info!(
                        "Agent payload received for request {} (buffer size: {})",
                        request_id, buffer.len()
                    );
                }
                Err(e) => {
                    error!(
                        "Failed to lock request buffer for {}: {} - payload lost!",
                        request_id, e
                    );
                }
            }
        } else {
            error!("No buffer found for request: {} - payload lost!", request_id);
        }
    } else {
        // No active request - try to route to any existing buffer (late payload scenario)
        let any_request_id = REQUEST_DATA.iter().next().map(|entry| entry.key().clone());

        if let Some(request_id) = any_request_id {
            warn!(
                "No active request - routing late agent payload to buffer: {}",
                request_id
            );
            // Same early trace extraction as the active-request branch above — we
            // have a concrete request_id to correlate against here too.
            if let Some((_, config, log_processor)) = send_context {
                if config.new_relic.collect_trace_id {
                    crate::event_loop::extract_and_coordinate_trace_id(
                        &payload_bytes,
                        &request_id,
                        config,
                        log_processor,
                    )
                    .await;
                }
            }
            if let Some(entry) = REQUEST_DATA.get(&request_id) {
                if let Ok(mut buffer) = entry.agent_buffer.lock() {
                    buffer.push(payload_bytes);
                    AGENT_PAYLOAD_NOTIFY.notify_waiters();
                    debug!(
                        "Stored late agent payload in buffer for {} (buffer size: {})",
                        request_id, buffer.len()
                    );
                }
            }
        } else {
            // No requests exist yet - store in orphaned buffer
            // Will be drained into the first request's buffer in create_request_processing_state()
            if let Ok(mut orphaned) = ORPHANED_PAYLOADS.lock() {
                orphaned.push(payload_bytes);
                info!(
                    "No active requests - stored agent payload in orphaned buffer (size: {})",
                    orphaned.len()
                );
            } else {
                error!("Failed to lock orphaned buffer - agent payload lost!");
            }
        }
    }
}

/// LMI routing: attribute the payload by the `aws.requestId` the agent embedded in it,
/// independent of any "current request" global. Concurrent invocations therefore never
/// cross-attribute. `ensure_lmi_request_slot` creates the slot if the payload beat its
/// `platform.start` to the pipe (cold-start race). Payloads with no transaction id
/// (metrics-only / log-only harvest — nothing to mis-attribute) are parked in the
/// orphaned buffer and drained into the next slot; the global is never consulted.
fn route_payload_by_embedded_request_id(payload_bytes: Vec<u8>) {
    use tracing::{debug, error, info, warn};

    match crate::apm::payload_parser::extract_request_id_from_payload_bytes(&payload_bytes) {
        Some(request_id) => {
            ensure_lmi_request_slot(&request_id);
            if let Some(entry) = REQUEST_DATA.get(&request_id) {
                match entry.agent_buffer.lock() {
                    Ok(mut buffer) => {
                        buffer.push(payload_bytes);
                        AGENT_PAYLOAD_NOTIFY.notify_waiters();
                        info!(
                            "LMI: agent payload received for request {} (buffer size: {})",
                            request_id,
                            buffer.len()
                        );
                    }
                    Err(e) => error!(
                        "LMI: failed to lock buffer for {}: {} - payload lost!",
                        request_id, e
                    ),
                }
            } else {
                error!(
                    "LMI: request slot missing for {} after ensure - payload lost!",
                    request_id
                );
            }
        }
        None => {
            if let Ok(mut orphaned) = ORPHANED_PAYLOADS.lock() {
                orphaned.push(payload_bytes);
                debug!(
                    "LMI: agent payload without transaction requestId parked in orphaned buffer (size: {})",
                    orphaned.len()
                );
            } else {
                warn!("LMI: failed to lock orphaned buffer - agent payload lost!");
            }
        }
    }
}

/// Send an agent payload to New Relic immediately, decoupled from any pairing with
/// `platform.report`, as its own background task — used when
/// `NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH` is enabled (serverless mode only, per the
/// caller's gate). Trace-id extraction already ran in the caller
/// (`route_payload_to_request_buffer`) before this was spawned. On failure, buffers
/// into `AGENT_BATCH_BUFFER` (unpaired) rather than dropping the payload, so it's
/// still picked up by the existing periodic-cleanup / `SHUTDOWN` drain.
fn spawn_immediate_agent_payload_send(
    request_id: &str,
    payload_bytes: Vec<u8>,
    newrelic_client: Arc<NewRelicClient>,
    config: Arc<ExtensionConfig>,
) {
    let arn = get_request_context(request_id)
        .and_then(|ctx_ref| {
            ctx_ref
                .lock()
                .ok()
                .map(|ctx| ctx.invoked_function_arn.clone())
                .filter(|arn| !arn.is_empty())
        })
        .unwrap_or_else(crate::get_global_fallback_arn);

    let handle_request_id = request_id.to_string();
    let handle = tokio::spawn(async move {
        // Trace-id extraction already ran in route_payload_to_request_buffer, before
        // this task was spawned — no need to repeat it here.
        let version_info = crate::version::VersionInfo::get_or_detect(config.new_relic.layer_version.clone());

        if let Err(e) = send_agent_payload_to_newrelic(
            &payload_bytes,
            &handle_request_id,
            &arn,
            &newrelic_client,
            &config,
            Some(&version_info),
        )
        .await
        {
            warn!(
                "Serverless mode: immediate send failed for request {} — buffering for retry: {}",
                handle_request_id, e
            );
            crate::agent::batch::add_to_batch(handle_request_id, payload_bytes, None, arn);
        }
    });

    push_pending_send_handle(request_id, handle);
}

/// Clear all per-request global state. Only compiled in test builds.
#[cfg(test)]
pub fn clear_request_state_for_test() {
    REQUEST_PROCESSORS.clear();
    REQUEST_DATA.clear();
    if let Ok(mut g) = ORPHANED_PAYLOADS.lock() { g.clear(); }
    if let Ok(mut g) = CURRENT_ACTIVE_REQUEST_ID.lock() { *g = None; }
    if let Ok(mut g) = TELEMETRY_CURRENT_REQUEST_ID.lock() { *g = None; }
}

#[cfg(test)]
mod mod_tests;
