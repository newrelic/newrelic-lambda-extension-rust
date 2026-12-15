// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0


use crate::sync_util::LockExt;
use tracing::{debug, error, info, trace, warn};
use crate::send::concurrent::{join_all_concurrently, BoxedFuture};
use crate::{
    config::ExtensionConfig,
    config::deployment::DeploymentContext,
    context::InvocationContext,
    newrelic::{client::NewRelicClient, flush::Flush, payload},
    telemetry::listener::TelemetryRecord,
};
use async_trait::async_trait;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

// Pre-interned attribute key constants — avoids per-record heap allocation of the same strings.
const ATTR_LEVEL: &str = "level";

const ATTR_LOG_PATTERN: &str = "newrelic.logPattern";
const ATTR_SOURCE: &str = "newrelic.source";
const ATTR_LOG_TYPE: &str = "_nr.logType";
const ATTR_AWS: &str = "aws";
const ATTR_LAMBDA_REQUEST_ID: &str = "lambda_request_id";
const ATTR_FAAS_EXECUTION: &str = "faas.execution";
const ATTR_FAAS_ARN: &str = "faas.arn";
const ATTR_TRACE_ID: &str = "trace.id";
const ATTR_ENTITY_GUID: &str = "entity.guid";
const ATTR_ENTITY_NAME: &str = "entity.name";
const ATTR_LMI_INSTANCE_ID: &str = "aws.lambda.managedInstance.instanceId";
const ATTR_LMI_INSTANCE_MAX_MEMORY: &str = "aws.lambda.managedInstance.instanceMaxMemory";

/// Recursively estimate the JSON byte size of a serde_json Value without allocating.
fn estimate_json_value_size(v: &serde_json::Value) -> usize {
    match v {
        serde_json::Value::String(s) => s.len() + 2, // surrounding quotes
        serde_json::Value::Number(n) => n.to_string().len(),
        serde_json::Value::Bool(b) => if *b { 4 } else { 5 },
        serde_json::Value::Null => 4,
        serde_json::Value::Array(arr) => {
            let inner: usize = arr.iter().map(estimate_json_value_size).sum();
            2 + inner + arr.len().saturating_sub(1) // [] + commas
        }
        serde_json::Value::Object(obj) => {
            // Each key-value pair: "key": value
            let inner: usize = obj.iter()
                .map(|(k, v)| k.len() + 4 + estimate_json_value_size(v)) // 4 = 2 quotes + colon + space
                .sum();
            2 + inner + obj.len().saturating_sub(1) // {} + commas
        }
    }
}

/// Estimate a log message's serialized JSON size in bytes without allocating.
/// Structural traversal replaces serde_json::to_string so no heap allocation occurs.
fn estimate_log_size(log: &payload::LogMessage) -> usize {
    const PER_LOG_OVERHEAD: usize = 8;
    let attrs_size: usize = log.attributes.iter()
        .map(|(k, v)| k.len() + 4 + estimate_json_value_size(v))
        .sum::<usize>()
        + log.attributes.len().saturating_sub(1) // commas between pairs
        + 2; // surrounding {}
    PER_LOG_OVERHEAD + log.message.len() + attrs_size
}

/// Counts how often `start_invocation_retry` was called while a prior retry task
/// was still in flight (i.e. `flush()` was not awaited between invocations). The
/// new call lets the previous task finish in the background instead of aborting
/// it — this counter makes the invariant violation observable without losing logs.
/// Tests in the child `processor_tests` module read/reset it directly.
static RETRY_INVARIANT_VIOLATIONS: AtomicU64 = AtomicU64::new(0);

use crate::apm::app::ApmApp;

/// Safe mutex operations that won't panic and allow graceful degradation.
///
/// Convention for this file:
///   - Use `safe_lock()` on mutexes that guard *external-facing state* (invocation context,
///     invocation start time) where a poisoned lock should degrade gracefully rather than crash.
///   - Use `.unwrap()` on mutexes that guard *internal pipeline state* (log_batch,
///     failed_logs_buffer, pending_flush_handles, etc.) where poisoning indicates a bug
///     that has already corrupted the pipeline — panicking is the safer choice.
trait SafeMutexOps<T> {
    fn safe_lock(&self) -> Option<std::sync::MutexGuard<'_, T>>;
}

impl<T> SafeMutexOps<T> for Mutex<T> {
    fn safe_lock(&self) -> Option<std::sync::MutexGuard<'_, T>> {
        match self.lock() {
            Ok(guard) => Some(guard),
            Err(e) => {
                error!("Mutex poisoned (extension will continue in degraded mode): {}", e);
                None
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LogType {
    Function,
    Platform,
    Extension,
}

impl LogType {
    fn from_record_type(s: &str) -> Self {
        match s {
            "platform"  => Self::Platform,
            "extension" => Self::Extension,
            _           => Self::Function,
        }
    }
}

/// The result of sending one log chunk: how many logs it held, and either success or the error
/// together with the logs handed back so the caller can carry them to the next invoke.
type ChunkOutcome = (usize, Result<(), (std::io::Error, Vec<payload::LogMessage>)>);

/// The LogProcessor is responsible for handling and transforming function and extension logs.
#[derive(Debug, Clone)]
pub struct LogProcessor {
    log_batch: Arc<Mutex<Vec<payload::LogMessage>>>,
    newrelic_client: Arc<NewRelicClient>,
    config: Arc<ExtensionConfig>,
    invocation_context: Arc<Mutex<InvocationContext>>,

    /// Per-request hold buffer for logs awaiting their `trace.id`. `Some` only when
    /// `collect_trace_id` is enabled. Drained per-request by `on_trace_id_extracted`.
    pending_logs: Option<Arc<Mutex<RequestLogBuffer>>>,

    /// Recent `request_id -> trace.id` associations. Lets post-extraction and
    /// late-delivered logs (any type) be stamped with the correct trace for their
    /// request. `Some` only when `collect_trace_id` is enabled.
    request_trace_ids: Option<Arc<Mutex<RequestTraceMap>>>,

    request_id_buffer: Arc<Mutex<Vec<payload::LogMessage>>>,

    invocation_start_time: Arc<Mutex<chrono::DateTime<chrono::Utc>>>,

    apm_app: Option<Arc<tokio::sync::RwLock<Option<ApmApp>>>>,
    failed_logs_buffer: Arc<Mutex<FailedBuffer>>,

    /// At most one auto-flush task can be in-flight at a time (guarded by is_auto_flushing).
    pending_flush_handles: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,

    /// Buffer for logs received during INIT phase before first INVOKE event
    pre_invoke_buffer: Arc<Mutex<Vec<payload::LogMessage>>>,

    /// Fallback ARN constructed from registration response (function_name + account_id + AWS_REGION)
    fallback_function_arn: Arc<Mutex<Option<String>>>,

    is_auto_flushing: Arc<std::sync::atomic::AtomicBool>,

    /// Handle for the start-of-invocation retry task; awaited in flush() before GET /next
    invocation_retry_handle: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,

    /// Fired when the processor transitions to fully drained (batch empty, no pending handles).
    /// Replaces the 2ms poll loop in wait_for_runtime_done_with_grace with a zero-overhead wait.
    drain_notify: Arc<tokio::sync::Notify>,
}

#[derive(Debug, Clone)]
struct FailedLogEntry {
    log_message: payload::LogMessage,
    original_request_id: String,
    retry_count: usize,
    log_type: LogType,
}

/// Configuration constants for batching and retry logic
const MAX_RETRIES: usize = 3;

/// Log chunks whose send failed and was kept for a later retry, since startup.
static LOG_SEND_FAILURES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many log chunks have failed to send so far; compare before and after a flush.
pub fn log_send_failure_count() -> u64 {
    LOG_SEND_FAILURES.load(std::sync::atomic::Ordering::Relaxed)
}
/// Per-LogType capacity. Each of Function/Platform/Extension has its own queue,
/// so the overall cap equals `MAX_FAILED_BUFFER_PER_TYPE * 3 = 300` — preserving
/// the original total. With per-type queues, eviction is O(1) (pop_front on the
/// type's own VecDeque) instead of O(n) scan across a shared buffer.
const MAX_FAILED_BUFFER_PER_TYPE: usize = 100;

/// Max number of recent `request_id -> trace.id` associations retained so that
/// logs delivered late (out of order, or during a later invocation) can still be
/// stamped with the correct trace for their request. Bounded to stay leak-proof
/// across a warm sandbox's lifetime; sized well above realistic Logs-API
/// delivery lag. Only allocated when `collect_trace_id` is enabled.
const MAX_TRACE_ID_MAP: usize = 128;

/// Bounded, insertion-ordered `request_id -> trace.id` map.
///
/// FIFO eviction past `MAX_TRACE_ID_MAP`: once that many newer requests have been
/// seen, the oldest request's logs are assumed fully delivered and its entry is
/// dropped. Lookup is O(1); the only per-log cost on the stamping path.
#[derive(Debug, Default)]
struct RequestTraceMap {
    by_request: std::collections::HashMap<String, String>,
    order: VecDeque<String>,
}

impl RequestTraceMap {
    fn new() -> Self {
        Self {
            by_request: std::collections::HashMap::new(),
            order: VecDeque::new(),
        }
    }

    /// Record (or refresh) the trace.id for a request. New keys are appended to
    /// the eviction order; on overflow the oldest key is evicted.
    fn insert(&mut self, request_id: &str, trace_id: &str) {
        if let Some(existing) = self.by_request.get_mut(request_id) {
            *existing = trace_id.to_string();
            return;
        }
        if self.order.len() >= MAX_TRACE_ID_MAP {
            if let Some(oldest) = self.order.pop_front() {
                self.by_request.remove(&oldest);
            }
        }
        self.order.push_back(request_id.to_string());
        self.by_request.insert(request_id.to_string(), trace_id.to_string());
    }

    fn get(&self, request_id: &str) -> Option<&str> {
        self.by_request.get(request_id).map(String::as_str)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_request.len()
    }
}

/// Per-request hold buffer for logs awaiting their `trace.id`.
///
/// In APM (and deferred serverless) mode a request's agent payload — the only source
/// of its `trace.id` — is processed one invocation late, and multiple requests overlap
/// (request N's logs are still arriving while N+1 runs, and N+1's payload is processed
/// while N+2 runs). A single global "waiting/extracted" flag cannot model that: it gets
/// flipped by the *previous* request's extraction and the *current* request's logs then
/// bypass buffering. Keying by request_id makes each request independent and removes the
/// race entirely — `on_trace_id_extracted(req)` drains only `req`'s bucket.
///
/// Bounded by total log count (`max_total`, from `NEW_RELIC_TRACE_ID_LOG_BUFFER_MAX`):
/// when exceeded, the oldest request's whole bucket is evicted and returned to the caller
/// to send unstamped (a trace that never arrived can't be stamped). Only allocated when
/// `collect_trace_id` is enabled.
#[derive(Debug)]
struct RequestLogBuffer {
    by_request: std::collections::HashMap<String, Vec<payload::LogMessage>>,
    order: VecDeque<String>,
    total: usize,
    max_total: usize,
}

impl RequestLogBuffer {
    fn new(max_total: usize) -> Self {
        Self {
            by_request: std::collections::HashMap::new(),
            order: VecDeque::new(),
            total: 0,
            max_total: max_total.max(1),
        }
    }

    /// Hold `log` under `request_id`. Returns any logs evicted to stay within
    /// `max_total` (oldest request first) so the caller can route them to the batch
    /// unstamped.
    fn push(&mut self, request_id: &str, log: payload::LogMessage) -> Vec<payload::LogMessage> {
        match self.by_request.get_mut(request_id) {
            Some(logs) => logs.push(log),
            None => {
                self.order.push_back(request_id.to_string());
                self.by_request.insert(request_id.to_string(), vec![log]);
            }
        }
        self.total += 1;

        let mut evicted = Vec::new();
        while self.total > self.max_total {
            let Some(oldest) = self.order.pop_front() else { break };
            if let Some(logs) = self.by_request.remove(&oldest) {
                self.total -= logs.len();
                evicted.extend(logs);
            }
        }
        evicted
    }

    /// Remove and return all logs held for `request_id` (for stamping on extraction).
    fn take(&mut self, request_id: &str) -> Vec<payload::LogMessage> {
        match self.by_request.remove(request_id) {
            Some(logs) => {
                self.total -= logs.len();
                self.order.retain(|r| r != request_id);
                logs
            }
            None => Vec::new(),
        }
    }

    /// Remove and return every held log (for shutdown / final flush).
    fn drain_all(&mut self) -> Vec<payload::LogMessage> {
        self.total = 0;
        self.order.clear();
        self.by_request.drain().flat_map(|(_, v)| v).collect()
    }

    fn has(&self, request_id: &str) -> bool {
        self.by_request.contains_key(request_id)
    }

    fn peek(&self, request_id: &str) -> &[payload::LogMessage] {
        self.by_request.get(request_id).map_or(&[], Vec::as_slice)
    }

    #[cfg(test)]
    fn len_for(&self, request_id: &str) -> usize {
        self.by_request.get(request_id).map_or(0, Vec::len)
    }

    #[cfg(test)]
    fn total(&self) -> usize {
        self.total
    }
}

/// Per-LogType failed-send retry queues. Splitting by type gives O(1) eviction
/// on overflow (FIFO per queue) and guarantees that a flood of one type's
/// failures can't crowd out the others — Function failures never evict
/// Platform or Extension failures, and vice versa.
#[derive(Debug)]
struct FailedBuffer {
    function: VecDeque<FailedLogEntry>,
    platform: VecDeque<FailedLogEntry>,
    extension: VecDeque<FailedLogEntry>,
}

impl FailedBuffer {
    fn new() -> Self {
        Self {
            function: VecDeque::new(),
            platform: VecDeque::new(),
            extension: VecDeque::new(),
        }
    }

    fn len(&self) -> usize {
        self.function.len() + self.platform.len() + self.extension.len()
    }

    fn is_empty(&self) -> bool {
        self.function.is_empty() && self.platform.is_empty() && self.extension.is_empty()
    }

    /// Push a new entry. On overflow, FIFO-evict the oldest entry of the same
    /// type (O(1)). Operators see a warn once per eviction so runaway failures
    /// remain visible.
    fn push(&mut self, entry: FailedLogEntry) {
        let log_type = entry.log_type;
        let queue = match log_type {
            LogType::Function => &mut self.function,
            LogType::Platform => &mut self.platform,
            LogType::Extension => &mut self.extension,
        };
        if queue.len() >= MAX_FAILED_BUFFER_PER_TYPE {
            let dropped = queue.pop_front();
            warn!(
                "failed_buffer[{:?}] at capacity ({}) — dropping the oldest log (request {})",
                log_type,
                MAX_FAILED_BUFFER_PER_TYPE,
                dropped.map_or("?".to_string(), |d| d.original_request_id)
            );
        }
        queue.push_back(entry);
    }

    /// Put a retried entry back at the oldest end, so a log that keeps failing does not block the
    /// newer failures behind it. A full queue drops the entry: it is the oldest, as in `push`.
    fn push_oldest(&mut self, entry: FailedLogEntry) {
        let queue = match entry.log_type {
            LogType::Function => &mut self.function,
            LogType::Platform => &mut self.platform,
            LogType::Extension => &mut self.extension,
        };
        if queue.len() >= MAX_FAILED_BUFFER_PER_TYPE {
            warn!("failed_buffer[{:?}] at capacity ({}) - dropping the retried log (request {})", entry.log_type, MAX_FAILED_BUFFER_PER_TYPE, entry.original_request_id);
            return;
        }
        queue.push_front(entry);
    }

    /// Like `drain_partitioned`, but only the entries of the newest failed request (the last
    /// entry pushed). Older requests stay for later invokes, one request per invoke.
    fn drain_newest_request(&mut self) -> (Vec<FailedLogEntry>, Vec<FailedLogEntry>) {
        let Some(newest) = self.function.back().or(self.platform.back()).or(self.extension.back()).map(|e| e.original_request_id.clone()) else {
            return (Vec::new(), Vec::new());
        };
        let mut take = |queue: &mut VecDeque<FailedLogEntry>| -> Vec<FailedLogEntry> {
            let (mine, rest): (Vec<_>, Vec<_>) = queue.drain(..).partition(|e| e.original_request_id == newest);
            *queue = rest.into();
            mine
        };
        let mut high = take(&mut self.function);
        high.extend(take(&mut self.platform));
        let low = take(&mut self.extension);
        (high, low)
    }

    /// Drain all entries, returning `(high_priority, low_priority)` matching the
    /// existing `start_invocation_retry` partition: Function + Platform first,
    /// then Extension.
    fn drain_partitioned(&mut self) -> (Vec<FailedLogEntry>, Vec<FailedLogEntry>) {
        let mut high: Vec<FailedLogEntry> =
            Vec::with_capacity(self.function.len() + self.platform.len());
        high.extend(self.function.drain(..));
        high.extend(self.platform.drain(..));
        let low: Vec<FailedLogEntry> = self.extension.drain(..).collect();
        (high, low)
    }

    /// Iterate all entries in priority order (Function, Platform, Extension).
    #[cfg(test)]
    fn iter_all(&self) -> impl Iterator<Item = &FailedLogEntry> {
        self.function
            .iter()
            .chain(self.platform.iter())
            .chain(self.extension.iter())
    }

    /// First-queued entry of a specific type (for FIFO eviction tests).
    #[cfg(test)]
    fn front_of(&self, log_type: LogType) -> Option<&FailedLogEntry> {
        match log_type {
            LogType::Function => self.function.front(),
            LogType::Platform => self.platform.front(),
            LogType::Extension => self.extension.front(),
        }
    }

    /// Count entries of a specific type.
    #[cfg(test)]
    fn len_of(&self, log_type: LogType) -> usize {
        match log_type {
            LogType::Function => self.function.len(),
            LogType::Platform => self.platform.len(),
            LogType::Extension => self.extension.len(),
        }
    }
}

/// Whether `log` was stamped as belonging to `request_id`.
fn log_is_for(log: &payload::LogMessage, request_id: &str) -> bool {
    log.attributes
        .get(ATTR_FAAS_EXECUTION)
        .and_then(|v| v.as_str())
        .is_some_and(|id| id == request_id)
}

fn log_is_error(log: &payload::LogMessage) -> bool {
    log.attributes
        .get(ATTR_LEVEL)
        .and_then(|v| v.as_str())
        .is_some_and(|level| level.eq_ignore_ascii_case("ERROR"))
}

/// A log of a request that was already decided to be a short invoke: dropped, or (when the
/// invoke recorded an error) kept only if it is an ERROR-level log.
fn is_filtered_by_short_invoke(log: &payload::LogMessage) -> bool {
    let Some(request_id) = log.attributes.get(ATTR_FAAS_EXECUTION).and_then(|v| v.as_str()) else {
        return false;
    };
    match crate::send::short_invoke::get(request_id) {
        Some(crate::send::short_invoke::ShortOutcome::Dropped) => true,
        Some(crate::send::short_invoke::ShortOutcome::ErrorKept) => !log_is_error(log),
        None => false,
    }
}

/// Extract structured log level from JSON record
/// Returns the uppercase level string if found in common level field names
fn get_structured_log_level(record: &serde_json::Value) -> Option<String> {
    if let serde_json::Value::Object(obj) = record {
        // Check common level field names used by various logging frameworks
        for level_key in &["level", "Level", "LogLevel", "log_level", "severity", "Severity"] {
            if let Some(level_value) = obj.get(*level_key) {
                if let Some(level_str) = level_value.as_str() {
                    return Some(level_str.to_uppercase());
                }
            }
        }
    }
    None
}

impl LogProcessor {
    
   
    pub fn new(
        newrelic_client: Arc<NewRelicClient>,
        config: Arc<ExtensionConfig>,
        invocation_context: Arc<Mutex<InvocationContext>>,
        apm_app: Option<Arc<tokio::sync::RwLock<Option<ApmApp>>>>,
    ) -> Self {
        let (pending_logs, request_trace_ids) = if config.new_relic.collect_trace_id {
            (
                Some(Arc::new(Mutex::new(RequestLogBuffer::new(
                    config.new_relic.trace_id_log_buffer_max,
                )))),
                Some(Arc::new(Mutex::new(RequestTraceMap::new()))),
            )
        } else {
            (None, None)
        };

        Self {
            log_batch: Arc::new(Mutex::new(Vec::new())),
            newrelic_client,
            config,
            invocation_context,
            pending_logs,
            request_trace_ids,
            request_id_buffer: Arc::new(Mutex::new(Vec::new())),
            invocation_start_time: Arc::new(Mutex::new(chrono::Utc::now())),
            failed_logs_buffer: Arc::new(Mutex::new(FailedBuffer::new())),
            apm_app,
            pending_flush_handles: Arc::new(Mutex::new(None)),
            pre_invoke_buffer: Arc::new(Mutex::new(Vec::new())),
            fallback_function_arn: Arc::new(Mutex::new(None)),
            is_auto_flushing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            invocation_retry_handle: Arc::new(Mutex::new(None)),
            drain_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Returns the drain notifier so the event loop can await it instead of polling.
    pub fn drain_notify(&self) -> Arc<tokio::sync::Notify> {
        self.drain_notify.clone()
    }

    /// Fires the drain notifier if the processor is fully drained.
    fn notify_if_drained(&self) {
        if self.is_drained() {
            self.drain_notify.notify_one();
        }
    }

   
    /// Add a log message directly to the batch (used by platform processor)
    pub fn add_log_to_batch(&self, log_message: payload::LogMessage) {
        if let Ok(mut batch) = self.log_batch.lock() {
            batch.push(log_message);
        }
    }

    /// Remove finished handles from `pending_flush_handles` so the vec doesn't grow
    /// unbounded over a long-lived warm container. Called from the auto-flush spawn
    /// path (before registering a new handle) and from `is_drained()`.
    fn reap_finished_flush_handles(&self) {
        if let Ok(mut handle) = self.pending_flush_handles.lock() {
            if handle.as_ref().map_or(false, |h| h.is_finished()) {
                *handle = None;
            }
        }
    }

    /// Keep the unsent batch to `MAX_FAILED_BUFFER_PER_TYPE` logs per log type (so three times
    /// that in total): past it, the oldest logs of that type are dropped. Not used in LMI,
    /// whose batch is flushed by size and would lose logs in normal operation.
    fn cap_batch_per_type(batch: &mut Vec<payload::LogMessage>) {
        if batch.len() <= MAX_FAILED_BUFFER_PER_TYPE {
            return;
        }
        const TYPES: [LogType; 3] = [LogType::Function, LogType::Platform, LogType::Extension];
        let index = |m: &payload::LogMessage| TYPES.iter().position(|t| *t == Self::log_type_from_message(m)).unwrap_or(0);
        let mut over = [0usize; 3];
        for m in batch.iter() {
            over[index(m)] += 1;
        }
        for (i, count) in over.iter_mut().enumerate() {
            *count = count.saturating_sub(MAX_FAILED_BUFFER_PER_TYPE);
            if *count > 0 {
                warn!(
                    "Log batch over {} {:?} logs - dropped the {} oldest",
                    MAX_FAILED_BUFFER_PER_TYPE, TYPES[i], count
                );
            }
        }
        batch.retain(|m| {
            let i = index(m);
            let drop_it = over[i] > 0;
            if drop_it {
                over[i] -= 1;
            }
            !drop_it
        });
    }

    /// Whether any log of `request_id` that is still unsent (batched or held for its
    /// trace id) is ERROR level.
    pub fn has_error_log_for(&self, request_id: &str) -> bool {
        let in_batch = self
            .log_batch
            .lock()
            .map(|b| b.iter().any(|l| log_is_for(l, request_id) && log_is_error(l)))
            .unwrap_or(false);
        in_batch
            || self
                .pending_logs
                .as_ref()
                .and_then(|p| p.lock().ok())
                .is_some_and(|p| p.peek(request_id).iter().any(log_is_error))
    }

    /// A short invoke was decided: apply it to the logs already collected for `request_id`
    /// (batched ones and ones held for a trace id). `errors_only` keeps its ERROR-level
    /// logs; otherwise all of its logs are dropped. Logs that arrive later are filtered
    /// the same way in `process_record`, through the `short_invoke` registry.
    pub fn apply_short_invoke(&self, request_id: &str, errors_only: bool) {
        let mut dropped = 0usize;
        if let Ok(mut batch) = self.log_batch.lock() {
            let before = batch.len();
            batch.retain(|l| !log_is_for(l, request_id) || (errors_only && log_is_error(l)));
            dropped += before - batch.len();
        }
        let held = self
            .pending_logs
            .as_ref()
            .and_then(|p| p.lock().ok().map(|mut p| p.take(request_id)))
            .unwrap_or_default();
        let (kept, discarded): (Vec<_>, Vec<_>) = held.into_iter().partition(|l| errors_only && log_is_error(l));
        dropped += discarded.len();
        if !kept.is_empty() {
            if let Ok(mut batch) = self.log_batch.lock() {
                batch.extend(kept);
            }
        }
        debug!(
            "APM mode (high): short invoke {} - dropped {} log(s) (errors only kept: {})",
            request_id, dropped, errors_only
        );
    }

    /// If `log_batch` has reached the auto-flush threshold, drain it and spawn a
    /// background task that ships the drained logs in 1 MB chunks with per-chunk
    /// retry. Shared by `process_record` (per-log push) and by bulk-insert paths
    /// (`on_trace_id_extracted`, `reset_trace_id_state`) so trace-buffer drains
    /// don't silently let the batch grow past the threshold.
    ///
    /// No-op when another auto-flush is already in flight (`is_auto_flushing`
    /// mutex). Returns with the batch untouched when no ARN is available.
    fn try_spawn_auto_flush(&self) {
        const FLUSH_THRESHOLD: usize = 25;
        const LMI_FLUSH_THRESHOLD_BYTES: usize = 1_000_000;

        let is_lmi = self.config.deployment.is_lmi();

        // High tier: logs are never flushed on a count. They go out only with the batch an
        // invoke starts once it is known to be long, so here the batch just stays bounded.
        if self.config.extension.send_tier == crate::send::SendTier::High && !is_lmi {
            Self::cap_batch_per_type(&mut self.log_batch.lock().unwrap_or_else(std::sync::PoisonError::into_inner));
            return;
        }

        let logs_to_send = {
            let mut batch = self.log_batch.lock_safe();
            let should_flush = if self.config.deployment.is_lmi() {
                let batch_bytes: usize = batch.iter().map(estimate_log_size).sum();
                batch_bytes >= LMI_FLUSH_THRESHOLD_BYTES
            } else {
                batch.len() >= FLUSH_THRESHOLD
            };
            // Every mode but LMI caps the logs that stay unsent; a batch the flush takes is never cut.
            if !should_flush {
                if !is_lmi {
                    Self::cap_batch_per_type(&mut batch);
                }
                return;
            }
            // Atomically claim the flush slot; abort if another flush is already running.
            if self.is_auto_flushing.swap(true, Ordering::AcqRel) {
                debug!("Auto-flush already in progress - skipping to prevent infinite loop");
                if !is_lmi {
                    Self::cap_batch_per_type(&mut batch);
                }
                return;
            }
            std::mem::take(&mut *batch)
        };

        debug!(
            "Auto-flushing batch of {} logs (threshold={})",
            logs_to_send.len(),
            FLUSH_THRESHOLD
        );

        let client = Arc::clone(&self.newrelic_client);
        let config = Arc::clone(&self.config);
        let context = match self.invocation_context.lock() {
            Ok(guard) => guard.clone(),
            Err(_) => {
                warn!("Invocation context mutex poisoned — skipping auto-flush");
                return;
            }
        };
        let processor_clone = self.clone();

        let auto_flush_arn = if !context.invoked_function_arn.is_empty() {
            context.invoked_function_arn.clone()
        } else {
            let fallback = self.get_best_available_arn();
            if fallback.is_empty() {
                error!(
                    "BLOCKED: Auto-flush skipped - no ARN available (request_id: '{}', {} logs returned to batch)",
                    context.request_id,
                    logs_to_send.len()
                );
                if let Ok(mut batch) = self.log_batch.lock() {
                    batch.extend(logs_to_send);
                    if !is_lmi {
                        Self::cap_batch_per_type(&mut batch);
                    }
                }
                self.is_auto_flushing.store(false, Ordering::Release);
                return;
            }
            fallback
        };

        let handle = tokio::spawn(async move {
            const MAX_PAYLOAD_SIZE: usize = 1_000_000;
            let mut chunks: Vec<Vec<payload::LogMessage>> = Vec::new();
            let mut current_chunk = Vec::new();
            let mut current_size = 0;

            for log in logs_to_send {
                let log_size = estimate_log_size(&log);
                if current_size + log_size > MAX_PAYLOAD_SIZE && !current_chunk.is_empty() {
                    chunks.push(std::mem::take(&mut current_chunk));
                    current_size = 0;
                }
                current_chunk.push(log);
                current_size += log_size;
            }
            if !current_chunk.is_empty() {
                chunks.push(current_chunk);
            }

            let mut successful = 0;
            for chunk in chunks {
                let chunk_len = chunk.len();
                match processor_clone.try_send_chunk(&client, &config, chunk, &auto_flush_arn).await {
                    Ok(()) => {
                        successful += 1;
                    }
                    Err((e, failed_logs)) => {
                        if failed_logs.is_empty() {
                            error!(
                                "Auto-flush rejected by server ({} logs dropped): {}",
                                chunk_len, e
                            );
                        } else {
                            warn!(
                                "Auto-flush failed ({} logs), buffering for next-invoke retry: {}",
                                chunk_len, e
                            );
                            for log_message in failed_logs {
                                let entry = FailedLogEntry {
                                    log_type: LogProcessor::log_type_from_message(&log_message),
                                    log_message,
                                    original_request_id: context.request_id.clone(),
                                    retry_count: 0,
                                };
                                processor_clone.push_to_failed_buffer(entry);
                            }
                        }
                    }
                }
            }
            if successful > 0 {
                debug!("Auto-flush sent {} chunk(s) successfully", successful);
            }
            // Signal any grace-period waiter that this auto-flush task finished.
            processor_clone.notify_if_drained();
        });

        self.reap_finished_flush_handles();
        if let Ok(mut flush_handle) = self.pending_flush_handles.lock() {
            *flush_handle = Some(handle);
        }
        self.is_auto_flushing.store(false, Ordering::Release);
    }

    /// Current count of entries waiting in `failed_logs_buffer`. Used by the shutdown
    /// drain loop to decide whether another retry pass is worth running.
    pub fn failed_logs_buffer_len(&self) -> usize {
        self.failed_logs_buffer.lock().map(|b| b.len()).unwrap_or(0)
    }

    /// Shutdown-only flush that handles the "flush fails → entry re-queued → never
    /// retried" gap. Normal `flush()` awaits the retry handle set up by the last
    /// `start_invocation_retry()` call, but any chunk failures during that flush push
    /// entries back into `failed_logs_buffer`. On a normal invocation the next INVOKE
    /// picks them up; during SHUTDOWN there IS no next INVOKE, so those entries would
    /// be stranded.
    ///
    /// Loops `start_invocation_retry` + `flush` up to `MAX_RETRIES` extra times. The
    /// per-entry `retry_count` filter inside `start_invocation_retry` guarantees this
    /// terminates — entries that have already exceeded `MAX_RETRIES` are dropped with
    /// a warn from `push_to_failed_buffer` rather than retried forever.
    pub async fn flush_on_shutdown(&self) -> std::io::Result<()> {
        let first_result = self.flush().await;

        for attempt in 1..=MAX_RETRIES {
            let remaining = self.failed_logs_buffer_len();
            if remaining == 0 {
                return first_result;
            }
            debug!(
                "Shutdown drain: pass {} with {} log(s) still in failed_logs_buffer",
                attempt, remaining
            );
            self.start_invocation_retry_all();
            if let Err(e) = self.flush().await {
                warn!("Shutdown drain pass {} failed: {}", attempt, e);
                return Err(e);
            }
        }

        let final_remaining = self.failed_logs_buffer_len();
        if final_remaining > 0 {
            error!(
                "Shutdown: {} log(s) remained in failed_logs_buffer after {} retry passes — dropped",
                final_remaining, MAX_RETRIES
            );
        }
        first_result
    }

    /// Returns true when there is nothing pending to flush: no auto-flush is mid-spawn,
    /// log_batch is empty, and no auto-flush tasks are still in-flight.
    ///
    /// Gating on `is_auto_flushing` closes a TOCTOU window in the auto-flush spawn path:
    /// between `mem::take(log_batch)` and `pending_flush_handles.push(handle)` the batch
    /// is empty AND the handle isn't registered yet. Without this check the event loop
    /// would falsely conclude the batch is drained and skip the post-runtime.done grace
    /// period, dropping trailing logs that Lambda is still POSTing.
    ///
    /// Returns false on lock poisoning (conservative — prefer waiting the grace period
    /// over skipping it on an inconsistent state).
    pub fn is_drained(&self) -> bool {
        // Prune finished handles so the vec can't grow unbounded while we're checking.
        self.reap_finished_flush_handles();

        let not_flushing = !self.is_auto_flushing.load(Ordering::Acquire);
        let batch_empty = self.log_batch.lock().map(|b| b.is_empty()).unwrap_or(false);
        let no_pending = self
            .pending_flush_handles
            .lock()
            .map(|h| h.as_ref().map_or(true, |jh| jh.is_finished()))
            .unwrap_or(false);
        not_flushing && batch_empty && no_pending
    }

   
    pub fn update_invocation_context(&self, new_context: Arc<Mutex<InvocationContext>>) {
        if let (Some(mut current), Some(new)) = (self.invocation_context.safe_lock(), new_context.safe_lock()) {
            current.request_id = new.request_id.clone();
            current.invoked_function_arn = new.invoked_function_arn.clone();
            current.trace_id = new.trace_id.clone();
        } else {
            warn!("Failed to update invocation context - mutex poisoned, extension continuing in degraded mode");
        }
    }
   
    pub fn set_invocation_start_time(&self, start_time: chrono::DateTime<chrono::Utc>) {
        if let Some(mut guard) = self.invocation_start_time.safe_lock() {
            *guard = start_time;
        } else {
            warn!("Failed to update invocation start time - mutex poisoned, extension continuing in degraded mode");
        }
    }

   
    /// Stamp the AWS request-id attributes (`lambda_request_id` + `faas.execution`)
    /// onto a log. No-op for empty / `"unknown"` ids so an uncorrelated log ships
    /// without a request id rather than with a placeholder.
    fn stamp_request_id_attrs(log_message: &mut payload::LogMessage, request_id: &str) {
        if request_id.is_empty() || request_id == "unknown" {
            return;
        }
        let mut aws_attrs = serde_json::Map::new();
        aws_attrs.insert(
            ATTR_LAMBDA_REQUEST_ID.to_string(),
            serde_json::Value::String(request_id.to_string()),
        );
        log_message
            .attributes
            .insert(ATTR_AWS.to_string(), serde_json::Value::Object(aws_attrs));
        log_message.attributes.insert(
            ATTR_FAAS_EXECUTION.to_string(),
            serde_json::Value::String(request_id.to_string()),
        );
    }

    pub fn apply_current_invocation_metadata(
        &self,
        mut log_message: payload::LogMessage,
        per_record_request_id: Option<&str>,
    ) -> payload::LogMessage {
        if let Some(context) = self.invocation_context.safe_lock() {
            // REQUEST_ID resolution is deployment-dependent (type-driven; LMI_SUPPORT.md §6).
            //
            // Normal Lambda: one invocation in flight at a time. The event loop updates the
            // context on INVOKE, but telemetry logs arrive asynchronously, so a late log from
            // request_A could otherwise be stamped with request_B. We prefer
            // TELEMETRY_CURRENT_REQUEST_ID (set on platform.start) and fall back to the
            // context. THIS BRANCH IS UNCHANGED — `per_record_request_id` is ignored.
            //
            // LMI: invocations run concurrently and there is NO INVOKE, so any process-wide
            // "current request" is wrong. Correlate strictly by the requestId carried on THIS
            // record; if the record has none (plain-text logs), ship uncorrelated rather than
            // mis-stamp. See NR-579360.
            let effective_request_id = match self.config.deployment {
                DeploymentContext::Lmi => per_record_request_id.unwrap_or("").to_string(),
                DeploymentContext::Normal { .. } => crate::request::TELEMETRY_CURRENT_REQUEST_ID
                    .lock()
                    .ok()
                    .and_then(|guard| guard.clone())
                    .filter(|id| !id.is_empty())
                    .unwrap_or_else(|| context.request_id.clone()),
            };

            Self::stamp_request_id_attrs(&mut log_message, &effective_request_id);

            // Stamp trace.id from the recent request->trace map (populated when the
            // agent payload for this request was parsed). Covers post-extraction and
            // late-delivered logs of any type; keyed by request so a straggler from an
            // earlier request gets ITS trace, not the current invocation's.
            if !effective_request_id.is_empty() && effective_request_id != "unknown" {
                if let Some(ref trace_map) = self.request_trace_ids {
                    if let Some(trace_id) = trace_map.lock_safe().get(&effective_request_id) {
                        log_message.attributes.insert(ATTR_TRACE_ID.to_string(),
                            serde_json::Value::String(trace_id.to_string()));
                    }
                }
            }

            // Always use best available ARN (prefer invoked_function_arn, fallback to global context ARN)
            let arn = if !context.invoked_function_arn.is_empty() {
                context.invoked_function_arn.clone()
            } else {
                // Use fallback ARN from LogProcessor or global context
                self.get_best_available_arn()
            };

            if !arn.is_empty() {
                log_message.attributes.insert(ATTR_FAAS_ARN.to_string(),
                    serde_json::Value::String(arn));
            }
        } else {
            warn!("Cannot apply invocation metadata - context mutex poisoned, log will be sent without metadata");
        }
        
        if let Some(ref apm_app_arc) = self.apm_app {
            if let Ok(apm_guard) = apm_app_arc.try_read() {
                if let Some(ref app) = *apm_guard {
                    let entity_guid = app.get_entity_guid();
                    if !entity_guid.is_empty() {
                        log_message.attributes.insert(ATTR_ENTITY_GUID.to_string(),
                            serde_json::Value::String(entity_guid.to_string()));
                    }
                    let entity_name = app.get_app_name();
                    if !entity_name.is_empty() {
                        log_message.attributes.insert(ATTR_ENTITY_NAME.to_string(),
                            serde_json::Value::String(entity_name.to_string()));
                    }
                }
            }
        }

        if let Some(meta) = crate::telemetry::managed_instance::try_read_metadata() {
            log_message.attributes.insert(
                ATTR_LMI_INSTANCE_ID.to_string(),
                serde_json::Value::String(meta.instance_id),
            );
            if let Some(max_memory) = meta.instance_max_memory {
                log_message.attributes.insert(
                    ATTR_LMI_INSTANCE_MAX_MEMORY.to_string(),
                    serde_json::Value::Number(max_memory.into()),
                );
            }
        }

        log_message
    }

   
    pub async fn process_record(&self, record: TelemetryRecord) {
        match record.record_type.as_str() {
            "function" => {
                if !self.config.extension.send_function_logs {
                    return;
                }
            }
            "extension" => {
                if !self.config.extension.send_extension_logs {
                    return;
                }
                // During shutdown, don't forward the extension's OWN logs to New Relic.
                // The authoritative "telemetry dropped" record is sent directly as one
                // structured diagnostic, so these re-ingested stdout copies (e.g. the
                // reconnect-failure error and the drop summary) would just be duplicates.
                // CloudWatch still has them; function/platform logs are unaffected.
                if crate::IS_SHUTTING_DOWN.load(std::sync::atomic::Ordering::Relaxed) {
                    return;
                }
            }
            "platform" => {
                if !self.config.extension.send_platform_logs {
                    return;
                }
            }
            _ => {
                trace!("Processing unknown log type: {}", record.record_type);
            }
        }
        
        // Compute message string ONCE, passed to to_log_message to avoid
        // double-serialization of non-String records.
        //
        // An object record is re-serialized back into a string so every field the
        // customer logged is preserved, instead of keeping only `message`. The
        // String arm is untouched.
        let message_owned: String = match &record.record {
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Object(_) => {
                serde_json::to_string(&record.record).unwrap_or_default()
            }
            other => other.to_string(),
        };

        if let Some(mut log_message) = self.to_log_message_with_msg(&record, message_owned.clone()) {
            // Per-record request id (JSON logs >= 2022-12-13 carry `requestId`; some runtimes
            // use `AWSRequestId`). Plain-text logs carry neither → None → shipped uncorrelated.
            let per_record_request_id = crate::request::record_request_id(&record.record);

            // LMI: stamp the request id NOW, before any buffering. Under LMI the global
            // invocation context is never populated (no INVOKE), so logs flow through
            // pre_invoke_buffer and never reach the apply_current_invocation_metadata call
            // below — stamping here ensures the correct per-record id ships with the log.
            // Normal Lambda is untouched (this arm is a no-op; Normal still stamps at the
            // apply_current_invocation_metadata call site as before).
            match self.config.deployment {
                DeploymentContext::Lmi => {
                    if let Some(ref rid) = per_record_request_id {
                        Self::stamp_request_id_attrs(&mut log_message, rid);
                    }
                }
                DeploymentContext::Normal { .. } => {}
            }

            // Read context ONCE — avoids repeated mutex lock/unlock cycles per record.
            let (has_arn, has_valid_request_id) = {
                let context = match self.invocation_context.lock() {
                    Ok(guard) => guard,
                    Err(_) => {
                        error!("Invocation context mutex poisoned — dropping log record");
                        return;
                    }
                };
                (
                    !context.invoked_function_arn.is_empty(),
                    !context.request_id.is_empty() && context.request_id != "unknown",
                )
            };

            if !has_arn {
                let mut pre_invoke_buf = self.pre_invoke_buffer.lock_safe();
                pre_invoke_buf.push(log_message);
                return;
            }

            // request_id_buffer holds a log until the INVOKE-populated context gains a
            // request_id. Under LMI there is no INVOKE, so this hold would never drain — and
            // the per-record id was already stamped above. Park only on Normal Lambda; under
            // LMI fall through so the (already-stamped, possibly-uncorrelated) log ships.
            if !has_valid_request_id {
                match self.config.deployment {
                    DeploymentContext::Normal { .. } => {
                        let mut request_buffer = self.request_id_buffer.lock_safe();
                        request_buffer.push(log_message);
                        return;
                    }
                    DeploymentContext::Lmi => {}
                }
            }

            let log_message = self.apply_current_invocation_metadata(log_message, per_record_request_id.as_deref());

            // High tier: a late log of a request already decided to be a short invoke.
            if is_filtered_by_short_invoke(&log_message) {
                return;
            }

            // trace.id buffering (only when collect_trace_id is on). Hold each log under
            // its own request_id until that request's trace.id is known, then stamp + send.
            // apply_current_invocation_metadata already stamped trace.id if the request's
            // trace was known (late log for an already-extracted request) — those skip the
            // hold and go straight to the batch.
            if let Some(ref pending) = self.pending_logs {
                let already_stamped = log_message.attributes.contains_key(ATTR_TRACE_ID);
                if !already_stamped {
                    // The request this log belongs to (stamped by apply as faas.execution).
                    let req = log_message
                        .attributes
                        .get(ATTR_FAAS_EXECUTION)
                        .and_then(|v| v.as_str())
                        .map(str::to_string);

                    if let Some(req) = req {
                        // Hold it; capacity overflow evicts the oldest request's logs,
                        // which we route to the batch unstamped (no trace available yet).
                        let evicted = pending.lock_safe().push(&req, log_message);
                        if !evicted.is_empty() {
                            debug!(
                                "pending_logs at capacity — routing {} log(s) to log_batch without trace.id",
                                evicted.len()
                            );
                            self.log_batch.lock_safe().extend(evicted);
                            self.try_spawn_auto_flush();
                        }
                        return;
                    }
                    // No request id yet (shouldn't happen post-apply): fall through to batch.
                }
            }

            {
                let mut batch = self.log_batch.lock_safe();
                batch.push(log_message);
            }
            self.try_spawn_auto_flush();
        } else {
            warn!("Failed to convert telemetry record to log message");
        }
    }


    /// Build LogMessage using a pre-computed message string (avoids re-serialization).
    fn to_log_message_with_msg(&self, record: &TelemetryRecord, message: String) -> Option<payload::LogMessage> {
        let timestamp = record.time.timestamp_millis();

        let mut attributes = serde_json::Map::new();

        let log_level = self.extract_log_level(&record.record, &message);
        attributes.insert(ATTR_LEVEL.to_string(), log_level.into());

        attributes.insert(ATTR_LOG_PATTERN.to_string(), "nr.DID_NOT_MATCH".into());

        attributes.insert(ATTR_SOURCE.to_string(), "api.logs".into());

        attributes.insert(
            ATTR_LOG_TYPE.to_string(),
            serde_json::Value::String(record.record_type.clone()),
        );

        Some(payload::LogMessage {
            timestamp,
            message,
            attributes,
        })
    }

    /// Derive LogType from the _nr.logType attribute stamped by to_log_message_with_msg.
    /// Safe default is Function (never drop).
    fn log_type_from_message(msg: &payload::LogMessage) -> LogType {
        msg.attributes
            .get("_nr.logType")
            .and_then(|v| v.as_str())
            .map(LogType::from_record_type)
            .unwrap_or(LogType::Function)
    }

    /// Extract log level from structured JSON or unstructured message string
    /// Priority: 1) Structured JSON fields, 2) Keyword patterns with word boundaries
    fn extract_log_level(&self, record: &serde_json::Value, message: &str) -> &'static str {
        // FIRST: Check for structured level field in JSON record
        if let Some(structured_level) = get_structured_log_level(record) {
            return match structured_level.as_str() {
                "TRACE" | "VERBOSE" => "TRACE",
                "DEBUG" => "DEBUG",
                "INFO" | "INFORMATION" => "INFO",
                "WARN" | "WARNING" => "WARN",
                "ERROR" | "FATAL" | "CRITICAL" => "ERROR",
                _ => "INFO",
            };
        }

        // FALLBACK: Position-priority parsing for unstructured logs
        // The earliest keyword match wins, because log level prefixes (e.g. [INFO], ERROR:)
        // appear at the start of the line, before any message body that might contain
        // level-like words (e.g. "No error detected").
        let search_limit = (0..=message.len().min(150))
            .rev()
            .find(|&i| message.is_char_boundary(i))
            .unwrap_or(0);
        let search_area = &message[..search_limit];
        let lower = search_area.to_lowercase();

        // Level keywords mapped to their output levels
        const LEVELS: &[(&str, &str)] = &[
            ("fatal", "ERROR"),
            ("critical", "ERROR"),
            ("error", "ERROR"),
            ("warning", "WARN"),
            ("warn", "WARN"),
            ("debug", "DEBUG"),
            ("trace", "TRACE"),
            ("info", "INFO"),
        ];

        // Find all keyword matches with valid word boundaries, pick earliest position
        let mut best_match: Option<(usize, &str)> = None;

        for &(keyword, level) in LEVELS {
            if let Some(pos) = lower.find(keyword) {
                // Check word boundaries to prevent false matches
                // Before: must be start of string or non-alphanumeric
                let before_ok = pos == 0 || {
                    let prev_byte = lower.as_bytes()[pos - 1];
                    !prev_byte.is_ascii_alphanumeric()
                };

                // After: must be end of string or non-alphanumeric
                let after_pos = pos + keyword.len();
                let after_ok = after_pos >= lower.len() || {
                    let next_byte = lower.as_bytes()[after_pos];
                    !next_byte.is_ascii_alphanumeric()
                };

                if before_ok && after_ok {
                    match best_match {
                        Some((best_pos, _)) if pos >= best_pos => {}
                        _ => best_match = Some((pos, level)),
                    }
                }
            }
        }

        match best_match {
            Some((_, level)) => level,
            None => "INFO",
        }
    }

    /// Construct ARN from registration response Format: arn:aws:lambda:{region}:{account_id}:function:{function_name}
    /// Store fallback ARN from registration response for emergency shutdown scenarios
    /// ARN is pre-constructed from registration data to ensure consistency
    pub fn set_fallback_arn(&self, registration_fallback_arn: &str) {
        if let Ok(mut arn_guard) = self.fallback_function_arn.lock() {
            *arn_guard = Some(registration_fallback_arn.to_string());
            debug!("Set registration fallback ARN: {}", registration_fallback_arn);
        }
    }

    /// Get best available ARN: check fallback_function_arn, then global context
    fn get_best_available_arn(&self) -> String {
        // First try LogProcessor's fallback ARN
        if let Ok(arn_guard) = self.fallback_function_arn.lock() {
            if let Some(ref arn) = *arn_guard {
                return arn.clone();
            }
        }
        
        // Fallback to global registration ARN
        crate::get_global_fallback_arn()
    }

    /// Add a failed log entry to its per-type queue (O(1) eviction via FailedBuffer).
    /// Function/Platform/Extension each have their own `MAX_FAILED_BUFFER_PER_TYPE`
    /// cap, so one type's flood can no longer crowd out the others.
    fn push_to_failed_buffer(&self, entry: FailedLogEntry) {
        if let Ok(mut buf) = self.failed_logs_buffer.lock() {
            buf.push(entry);
        }
    }

    fn push_oldest_to_failed_buffer(&self, entry: FailedLogEntry) {
        if let Ok(mut buf) = self.failed_logs_buffer.lock() {
            buf.push_oldest(entry);
        }
    }

    /// Snapshot (clone, don't drain) the current `log_batch` — for a caller
    /// that needs a write-ahead record of "what's about to be sent" *before*
    /// handing the real send off to something that might be aborted
    /// mid-flight (e.g. `SendScheduler`'s shared-budget bound in
    /// `SendTier::High` — see `event_loop::spawn_log_flush`). `flush()`
    /// itself still does the real drain (`mem::take`) at send time; this is
    /// purely a recovery copy, not a second source of truth.
    pub fn snapshot_batch_for_write_ahead(&self) -> Vec<payload::LogMessage> {
        self.log_batch.lock().map(|b| b.clone()).unwrap_or_default()
    }

    /// Re-queue a batch that a caller's send was aborted before finishing —
    /// routes through the exact same `failed_logs_buffer`/`start_invocation_retry`
    /// path used for a real per-chunk send failure, so the next invocation's
    /// already-existing retry pass (`start_invocation_retry`, called
    /// unconditionally every invocation) picks it up with proper
    /// `retry_count`/`MAX_RETRIES` handling and `original_request_id`
    /// attribution — no new retry machinery needed.
    pub fn requeue_aborted_batch(&self, batch: Vec<payload::LogMessage>, request_id: &str) {
        if batch.is_empty() {
            return;
        }
        warn!(
            "APM mode (high): log flush for {} aborted at the shared runtimeDone budget — \
             re-queuing {} log(s) for retry on the next invocation",
            request_id,
            batch.len()
        );
        for log_message in batch {
            let entry = FailedLogEntry {
                log_type: Self::log_type_from_message(&log_message),
                log_message,
                original_request_id: request_id.to_string(),
                retry_count: 0,
            };
            self.push_to_failed_buffer(entry);
        }
    }

    /// Drain the failed-log buffer and spawn a tracked retry task.
    /// The task runs concurrently with the Lambda function; flush() awaits it before GET /next.
    ///
    /// Must be called exactly once per invocation, before flush().
    /// Calling twice without an intervening flush() aborts the prior retry task and may lose in-flight logs.
    ///
    /// Retries the newest failed invocation only, so a backlog is spread over later invokes
    /// instead of landing on one. A log that fails again goes back to the oldest end.
    pub fn start_invocation_retry(&self) {
        self.start_retry(false);
    }

    /// Like `start_invocation_retry`, but for every failed invocation at once. Shutdown only:
    /// there is no later invoke to leave the rest to.
    fn start_invocation_retry_all(&self) {
        self.start_retry(true);
    }

    fn start_retry(&self, all: bool) {
        // Drain atomically per-type — release lock before any async work.
        // The drain returns (Function+Platform, Extension) already split.
        let (high_pri, low_pri): (Vec<_>, Vec<_>) = {
            let mut buf = self.failed_logs_buffer.lock_safe();
            if buf.is_empty() {
                return;
            }
            if all { buf.drain_partitioned() } else { buf.drain_newest_request() }
        };

        let prepare = |group: Vec<FailedLogEntry>| -> Vec<FailedLogEntry> {
            group.into_iter()
                .filter(|e| e.retry_count < MAX_RETRIES)
                .map(|mut e| { e.retry_count += 1; e })
                .collect()
        };
        let high_pri = prepare(high_pri);
        let low_pri  = prepare(low_pri);

        if high_pri.is_empty() && low_pri.is_empty() {
            debug!("start_invocation_retry: all entries exceeded MAX_RETRIES, nothing to send");
            return;
        }

        let client     = Arc::clone(&self.newrelic_client);
        let config     = Arc::clone(&self.config);
        let proc_clone = self.clone();
        let arn        = self.get_best_available_arn();

        let handle = tokio::spawn(async move {
            async fn send_with_rebuffer(
                entries: Vec<FailedLogEntry>,
                client: &NewRelicClient,
                config: &ExtensionConfig,
                arn: &str,
                proc: &LogProcessor,
            ) {
                if entries.is_empty() { return; }

                const MAX_PAYLOAD_SIZE: usize = 1_000_000;
                let mut chunks: Vec<Vec<FailedLogEntry>> = Vec::new();
                let mut current: Vec<FailedLogEntry> = Vec::new();
                let mut current_size = 0usize;

                for entry in entries {
                    let sz = estimate_log_size(&entry.log_message);
                    if current_size + sz > MAX_PAYLOAD_SIZE && !current.is_empty() {
                        chunks.push(std::mem::take(&mut current));
                        current_size = 0;
                    }
                    current_size += sz;
                    current.push(entry);
                }
                if !current.is_empty() { chunks.push(current); }

                for chunk in chunks {
                    let batch: Vec<_> = chunk.iter().map(|e| e.log_message.clone()).collect();
                    let origin_req = chunk.first()
                        .map(|e| e.original_request_id.as_str())
                        .unwrap_or("?");
                    // Use try_send_chunk so a single transient network
                    // blip doesn't consume an entire invocation-retry slot. That helper
                    // applies MAX_RETRIES retries with exponential backoff per chunk.
                    match proc.try_send_chunk(client, config, batch, arn).await {
                        Ok(()) => {
                            info!("Invocation retry: sent {} logs successfully (origin req: {})", chunk.len(), origin_req);
                        }
                        Err((e, returned_logs)) => {
                            if returned_logs.is_empty() {
                                error!("Invocation retry: non-retryable error, {} logs permanently dropped (origin req: {}): {}", chunk.len(), origin_req, e);
                            } else {
                                warn!("Invocation retry send failed after in-task retries: {} — re-buffering {} logs (origin req: {})", e, chunk.len(), origin_req);
                                for entry in chunk {
                                    proc.push_oldest_to_failed_buffer(entry);
                                }
                            }
                        }
                    }
                }
            }

            send_with_rebuffer(high_pri, &client, &config, &arn, &proc_clone).await;
            send_with_rebuffer(low_pri,  &client, &config, &arn, &proc_clone).await;
        });

        let mut slot = self.invocation_retry_handle.lock_safe();
        if let Some(prev) = slot.take() {
            if !prev.is_finished() {
                // Invariant: flush() should have been awaited between two
                // start_invocation_retry calls. When it wasn't, abort()ing the prior
                // task would drop whatever logs it was sending. Instead spawn a
                // background await so the old task completes in parallel with the new
                // one; they operate on disjoint drains of failed_logs_buffer (the old
                // task already captured its entries at spawn time).
                let n = RETRY_INVARIANT_VIOLATIONS.fetch_add(1, Ordering::Relaxed) + 1;
                warn!(
                    "start_invocation_retry called with prior task still running \
                     (total invariant violations: {}); awaiting prior in background",
                    n
                );
                tokio::spawn(async move {
                    if let Err(e) = prev.await {
                        warn!("Prior invocation retry task ended with error: {}", e);
                    }
                });
            } else {
                // Prior task already finished; just drop its handle.
                drop(prev);
            }
        }
        *slot = Some(handle);
    }

    /// Transfer logs from pre_invoke_buffer to log_batch with ARN/request_id added
    /// Only processes logs if invocation context is valid. Invalid context leaves logs in buffer.
    pub fn process_pre_invoke_logs(&self) {
        let context_valid = {
            if let Some(context) = self.invocation_context.safe_lock() {
                !context.invoked_function_arn.is_empty() 
                    && !context.request_id.is_empty() 
                    && context.request_id != "unknown"
            } else {
                false
            }
        };
        
        if !context_valid {
            let buf_size = self.pre_invoke_buffer.lock_safe().len();
            if buf_size > 0 {
                debug!("Skipping pre-invoke log processing - context not ready yet ({} logs waiting)", buf_size);
            }
            return;
        }
        
        let mut pre_invoke_logs = {
            let mut buf = self.pre_invoke_buffer.lock_safe();
            std::mem::take(&mut *buf)
        };
        
        if pre_invoke_logs.is_empty() {
            return;
        }
        
        debug!("Processing {} pre-invoke logs with invocation metadata", pre_invoke_logs.len());
        
        // At this point, context is guaranteed valid - stamp all logs
        for log in &mut pre_invoke_logs {
            if let Some(context) = self.invocation_context.safe_lock() {
                log.attributes.insert("faas.arn".to_string(),
                    serde_json::Value::String(context.invoked_function_arn.clone()));
                
                // Stamp request_id in New Relic expected format
                let mut aws_attrs = serde_json::Map::new();
                aws_attrs.insert("lambda_request_id".to_string(),
                    serde_json::Value::String(context.request_id.clone()));
                log.attributes.insert("aws".to_string(),
                    serde_json::Value::Object(aws_attrs));
                log.attributes.insert("faas.execution".to_string(),
                    serde_json::Value::String(context.request_id.clone()));
                
                // Stamp trace.id from the request->trace map if this request's
                // trace is already known (usually not yet for INIT-phase logs).
                if let Some(ref trace_map) = self.request_trace_ids {
                    if let Some(trace_id) = trace_map.lock_safe().get(&context.request_id) {
                        log.attributes.insert("trace.id".to_string(),
                            serde_json::Value::String(trace_id.to_string()));
                    }
                }
            }

            // Stamp entity.guid + entity.name if APM app available
            if let Some(ref apm_app_arc) = self.apm_app {
                if let Ok(apm_guard) = apm_app_arc.try_read() {
                    if let Some(ref app) = *apm_guard {
                        let entity_guid = app.get_entity_guid();
                        if !entity_guid.is_empty() {
                            log.attributes.insert(ATTR_ENTITY_GUID.to_string(),
                                serde_json::Value::String(entity_guid.to_string()));
                        }
                        let entity_name = app.get_app_name();
                        if !entity_name.is_empty() {
                            log.attributes.insert(ATTR_ENTITY_NAME.to_string(),
                                serde_json::Value::String(entity_name.to_string()));
                        }
                    }
                }
            }
        }

        // Every log above now carries faas.arn + aws.lambda_request_id + faas.execution
        // (context was validated non-empty before we started) — they are NEVER routed
        // without ARN + request_id, and no placeholders are used.
        //
        // Routing of the now-stamped logs:
        //  - trace.id already present (map hit), or trace collection disabled → batch now.
        //  - trace.id still missing AND collection enabled → HOLD under this request_id
        //    (the log already has ARN + request_id) so on_trace_id_extracted stamps
        //    trace.id and flushes it when this request's agent payload is processed.
        //    This is what gives cold-start INIT logs their trace.id.
        let mut to_batch: Vec<payload::LogMessage> = Vec::new();
        for log in pre_invoke_logs {
            let hold_for_trace = self.pending_logs.is_some()
                && !log.attributes.contains_key(ATTR_TRACE_ID);

            if hold_for_trace {
                // Key on the request_id we just stamped onto the log itself, so the
                // hold bucket can never disagree with what the log carries.
                let req = log
                    .attributes
                    .get(ATTR_FAAS_EXECUTION)
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                match (req, self.pending_logs.as_ref()) {
                    (Some(req), Some(pending)) => {
                        // Overflow eviction (if any) still carries ARN + request_id.
                        let evicted = pending.lock_safe().push(&req, log);
                        to_batch.extend(evicted);
                    }
                    // Defensive: faas.execution was just stamped, so this is unreachable;
                    // if it ever happens the log already has ARN + request_id, so batching
                    // it is still safe (just without trace.id).
                    (_, _) => to_batch.push(log),
                }
            } else {
                to_batch.push(log);
            }
        }

        if !to_batch.is_empty() {
            if let Ok(mut batch) = self.log_batch.lock() {
                batch.extend(to_batch);
            }
        }
    }

    /// In LMI mode there is no INVOKE event, so invocation context (ARN + request_id) is
    /// never set. This moves logs from pre_invoke_buffer into log_batch using the fallback
    /// ARN from platform.initStart, leaving request_id empty. Called by the heartbeat so
    /// these logs are not stuck indefinitely waiting for a context that never arrives.
    pub fn process_pre_invoke_logs_lmi(&self) {
        let arn = self.get_best_available_arn();
        if arn.is_empty() {
            debug!("LMI: skipping pre-invoke buffer drain — no ARN available yet");
            return;
        }

        let pre_invoke_logs = {
            let mut buf = self.pre_invoke_buffer.lock_safe();
            if buf.is_empty() {
                return;
            }
            std::mem::take(&mut *buf)
        };

        debug!("LMI: moving {} pre-invoke logs to batch using fallback ARN", pre_invoke_logs.len());

        let entity_guid = self.apm_app.as_ref().and_then(|arc| {
            arc.try_read().ok().and_then(|guard| {
                guard.as_ref().map(|app| app.get_entity_guid().to_string())
            })
        });

        let mut stamped = pre_invoke_logs;
        for log in &mut stamped {
            log.attributes.insert("faas.arn".to_string(), serde_json::Value::String(arn.clone()));
            if let Some(ref guid) = entity_guid {
                if !guid.is_empty() {
                    log.attributes.insert("entity.guid".to_string(), serde_json::Value::String(guid.clone()));
                }
            }
        }

        if let Ok(mut batch) = self.log_batch.lock() {
            batch.extend(stamped);
        }
        self.try_spawn_auto_flush();
    }

    /// Send pre-invoke logs on shutdown with last request ID (or force flush with marker in error cases)
    /// Normal case: Use last request ID from previous invocation
    /// Error case (crash before first invoke): Send with nr.forceFlushed=true marker
    pub async fn flush_pre_invoke_buffer_on_shutdown(&self) -> std::io::Result<()> {
        let mut pre_invoke_logs = {
            let mut buf = self.pre_invoke_buffer.lock_safe();
            std::mem::take(&mut *buf)
        };
        
        if pre_invoke_logs.is_empty() {
            debug!("No pre-invoke logs to flush on shutdown");
            return Ok(());
        }
        
        // Try to get last request ID from previous invocations
        let last_context = if let Ok(guard) = crate::event_loop::LAST_REQUEST_CONTEXT.lock() {
            guard.as_ref().cloned()
        } else {
            None
        };
        
        let function_arn = if let Some(context) = self.invocation_context.safe_lock() {
            if !context.invoked_function_arn.is_empty() {
                context.invoked_function_arn.clone()
            } else {
                self.fallback_function_arn.lock()
                    .ok()
                    .and_then(|guard| guard.as_ref().cloned())
                    .unwrap_or_else(String::new)
            }
        } else {
            String::new()
        };
        
        match last_context {
            Some((request_id, arn)) => {
                info!("Shutdown: Sending {} pre-invoke logs with last request ID: {}", pre_invoke_logs.len(), request_id);
                
                let use_arn = if !arn.is_empty() { arn } else { function_arn };
                
                for log in &mut pre_invoke_logs {
                    if !use_arn.is_empty() {
                        log.attributes.insert("faas.arn".to_string(),
                            serde_json::Value::String(use_arn.clone()));
                    }
                    // Create nested AWS structure: {"aws": {"lambda_request_id": "..."}}
                    let mut aws_attrs = serde_json::Map::new();
                    aws_attrs.insert("lambda_request_id".to_string(),
                        serde_json::Value::String(request_id.clone()));
                    log.attributes.insert("aws".to_string(),
                        serde_json::Value::Object(aws_attrs));
                    log.attributes.insert("faas.execution".to_string(),
                        serde_json::Value::String(request_id.clone()));
                    
                    // Add entity.guid + entity.name if in APM mode
                    if let Some(ref apm_app_arc) = self.apm_app {
                        if let Ok(apm_guard) = apm_app_arc.try_read() {
                            if let Some(ref app) = *apm_guard {
                                let entity_guid = app.get_entity_guid();
                                if !entity_guid.is_empty() {
                                    log.attributes.insert(ATTR_ENTITY_GUID.to_string(),
                                        serde_json::Value::String(entity_guid.to_string()));
                                }
                                let entity_name = app.get_app_name();
                                if !entity_name.is_empty() {
                                    log.attributes.insert(ATTR_ENTITY_NAME.to_string(),
                                        serde_json::Value::String(entity_name.to_string()));
                                }
                            }
                        }
                    }
                }

                let client = Arc::clone(&self.newrelic_client);
                let config = Arc::clone(&self.config);
                
                Self::send_logs_with_chunking(&client, &config, pre_invoke_logs, &use_arn).await;
            }
            None => {
                // Error case: Crash/shutdown before first invoke - force flush with marker
                warn!("Shutdown before first invoke (error/crash) - force flushing {} pre-invoke logs with nr.forceFlushed marker", pre_invoke_logs.len());
                
                if function_arn.is_empty() {
                    error!("Cannot flush pre-invoke logs: no ARN available (neither from INVOKE nor registration)");
                    return Ok(());
                }
                
                for log in &mut pre_invoke_logs {
                    log.attributes.insert("faas.arn".to_string(),
                        serde_json::Value::String(function_arn.clone()));
                    // Create nested AWS structure: {"aws": {"lambda_request_id": "..."}}
                    let mut aws_attrs = serde_json::Map::new();
                    aws_attrs.insert("lambda_request_id".to_string(),
                        serde_json::Value::String("INIT_PHASE_LOGS".to_string()));
                    log.attributes.insert("aws".to_string(),
                        serde_json::Value::Object(aws_attrs));
                    log.attributes.insert("nr.forceFlushed".to_string(),
                        serde_json::Value::Bool(true));
                    
                    // Add entity.guid + entity.name if in APM mode
                    if let Some(ref apm_app_arc) = self.apm_app {
                        if let Ok(apm_guard) = apm_app_arc.try_read() {
                            if let Some(ref app) = *apm_guard {
                                let entity_guid = app.get_entity_guid();
                                if !entity_guid.is_empty() {
                                    log.attributes.insert(ATTR_ENTITY_GUID.to_string(),
                                        serde_json::Value::String(entity_guid.to_string()));
                                }
                                let entity_name = app.get_app_name();
                                if !entity_name.is_empty() {
                                    log.attributes.insert(ATTR_ENTITY_NAME.to_string(),
                                        serde_json::Value::String(entity_name.to_string()));
                                }
                            }
                        }
                    }
                }

                let client = Arc::clone(&self.newrelic_client);
                let config = Arc::clone(&self.config);
                
                Self::send_logs_with_chunking(&client, &config, pre_invoke_logs, &function_arn).await;
            }
        }
        
        Ok(())
    }

   
    /// Whether trace.id collection is enabled (the per-request buffer is allocated).
    /// Lets callers skip payload parsing entirely when the feature is off.
    pub fn is_trace_collection_enabled(&self) -> bool {
        self.pending_logs.is_some()
    }

    /// Test-only: hold a log under `request_id` in the per-request pending buffer,
    /// mirroring how `process_record` parks a function/extension log while its
    /// trace.id is still unknown. Lets tests outside this module (e.g.
    /// `request::mod_tests`) set up a "log held, waiting for trace.id" fixture without
    /// reaching into `pending_logs` directly (private to this module).
    #[cfg(test)]
    pub(crate) fn test_hold_log(&self, request_id: &str, message: &str) {
        if let Some(ref pending) = self.pending_logs {
            if let Ok(mut buf) = pending.lock() {
                let _ = buf.push(
                    request_id,
                    payload::LogMessage {
                        timestamp: 0,
                        message: message.to_string(),
                        attributes: serde_json::Map::new(),
                    },
                );
            }
        }
    }

    /// Whether logs for `request_id` are still held waiting for a trace.id. The
    /// `high` tier only waits for the agent payload when this is true.
    pub fn has_held_logs_for(&self, request_id: &str) -> bool {
        self.pending_logs
            .as_ref()
            .and_then(|p| p.lock().ok())
            .is_some_and(|p| p.has(request_id))
    }

    /// Test-only: number of logs still held (not yet stamped + routed) for `request_id`.
    #[cfg(test)]
    pub(crate) fn test_pending_logs_len_for(&self, request_id: &str) -> usize {
        self.pending_logs
            .as_ref()
            .and_then(|p| p.lock().ok())
            .map_or(0, |p| p.len_for(request_id))
    }

    /// Test-only: number of logs currently sitting in the outbound batch.
    #[cfg(test)]
    pub(crate) fn test_log_batch_len(&self) -> usize {
        self.log_batch.lock().map_or(0, |b| b.len())
    }

    /// Best-effort current APM `entity.guid`; `None` when unavailable or not APM mode.
    fn current_entity_guid(&self) -> Option<String> {
        self.apm_app.as_ref().and_then(|arc| match arc.try_read() {
            Ok(guard) => guard
                .as_ref()
                .map(|app| app.get_entity_guid().to_string())
                .filter(|g| !g.is_empty()),
            Err(_) => None,
        })
    }

    /// Best-effort current APM `entity.name`; `None` when unavailable or not APM mode.
    fn current_entity_name(&self) -> Option<String> {
        self.apm_app.as_ref().and_then(|arc| match arc.try_read() {
            Ok(guard) => guard
                .as_ref()
                .map(|app| app.get_app_name().to_string())
                .filter(|n| !n.is_empty()),
            Err(_) => None,
        })
    }

    /// A request's `trace.id` has been extracted from its agent payload. Record it (so
    /// late logs of this request stamp via `apply_current_invocation_metadata`) and
    /// stamp + flush every log held for THIS request. Keyed by request, so it never
    /// touches another request's held logs — no global state, no race.
    pub async fn on_trace_id_extracted(&self, request_id: &str, trace_id: &str) -> std::io::Result<()> {
        // Record request -> trace.id FIRST, before any early return.
        if let Some(ref trace_map) = self.request_trace_ids {
            trace_map.lock_safe().insert(request_id, trace_id);
        }

        let Some(ref pending) = self.pending_logs else {
            return Ok(());
        };

        let mut logs = pending.lock_safe().take(request_id);
        if logs.is_empty() {
            return Ok(());
        }

        debug!(
            "Applied trace ID to {} buffered log(s) for request {}; routing to log_batch",
            logs.len(),
            request_id
        );

        let entity_guid_opt = self.current_entity_guid();
        let entity_name_opt = self.current_entity_name();
        for log in &mut logs {
            log.attributes.insert(ATTR_TRACE_ID.to_string(), trace_id.into());
            if let Some(ref guid) = entity_guid_opt {
                log.attributes.insert(
                    ATTR_ENTITY_GUID.to_string(),
                    serde_json::Value::String(guid.clone()),
                );
            }
            if let Some(ref name) = entity_name_opt {
                log.attributes.insert(
                    ATTR_ENTITY_NAME.to_string(),
                    serde_json::Value::String(name.clone()),
                );
            }
        }

        // Route through log_batch so ARN fallback chain, dedup, and chunked send apply.
        self.log_batch.lock_safe().extend(logs);
        self.try_spawn_auto_flush();
        Ok(())
    }

    /// Flush every still-held (trace-waiting) log to the batch WITHOUT a trace.id.
    /// Used on shutdown / final flush, where no further agent payload will arrive to
    /// supply the missing traces — better to send them untagged than drop them.
    pub fn flush_pending_logs_unstamped(&self) {
        let Some(ref pending) = self.pending_logs else {
            return;
        };
        let mut logs = pending.lock_safe().drain_all();
        if logs.is_empty() {
            return;
        }
        debug!(
            "flush_pending_logs_unstamped: routing {} trace-waiting log(s) to log_batch",
            logs.len()
        );
        if let Some(ref guid) = self.current_entity_guid() {
            for log in &mut logs {
                log.attributes.insert(
                    ATTR_ENTITY_GUID.to_string(),
                    serde_json::Value::String(guid.clone()),
                );
            }
        }
        if let Some(ref name) = self.current_entity_name() {
            for log in &mut logs {
                log.attributes.insert(
                    ATTR_ENTITY_NAME.to_string(),
                    serde_json::Value::String(name.clone()),
                );
            }
        }
        self.log_batch.lock_safe().extend(logs);
        self.try_spawn_auto_flush();
    }

   
   
    pub fn process_buffered_logs_with_request_id(&self, request_id: &str) {
        // Failed-log retry is now handled by start_invocation_retry() which spawns a tracked
        // task that is awaited in flush() before GET /next. Nothing to do here.

        let buffered_logs = {
            let mut buffer = self.request_id_buffer.lock_safe();
            std::mem::take(&mut *buffer)
        };
        
        if !buffered_logs.is_empty() {
            debug!("Processing {} buffered logs with new request_id: {}", buffered_logs.len(), request_id);
            
            // Capture ARN once outside the loop — context is stable at this point.
            let buffered_arn = {
                match self.invocation_context.lock() {
                    Ok(ctx) => {
                        if !ctx.invoked_function_arn.is_empty() {
                            ctx.invoked_function_arn.clone()
                        } else {
                            drop(ctx);
                            self.get_best_available_arn()
                        }
                    }
                    Err(_) => {
                        warn!("Invocation context mutex poisoned — using fallback ARN for buffered logs");
                        self.get_best_available_arn()
                    }
                }
            };

            for mut log_message in buffered_logs {
                // New Relic expects nested structure: {"aws": {"lambda_request_id": "..."}}
                let mut aws_attrs = serde_json::Map::new();
                aws_attrs.insert("lambda_request_id".to_string(),
                    serde_json::Value::String(request_id.to_string()));
                log_message.attributes.insert("aws".to_string(),
                    serde_json::Value::Object(aws_attrs));
                log_message.attributes.insert("faas.execution".to_string(),
                    serde_json::Value::String(request_id.to_string()));
                if !buffered_arn.is_empty() {
                    log_message.attributes.insert("faas.arn".to_string(),
                        serde_json::Value::String(buffered_arn.clone()));
                }
                
                if let Some(ref pending) = self.pending_logs {
                    // Resolve this request's trace.id from the request->trace map
                    // (populated when its agent payload was parsed).
                    let trace_id_opt: Option<String> = self.request_trace_ids.as_ref().and_then(|m| {
                        m.lock_safe().get(request_id).map(|s| s.to_string())
                    });

                    match trace_id_opt {
                        // Trace already known — stamp now and fall through to the batch.
                        Some(trace_id) => {
                            log_message.attributes.insert(
                                ATTR_TRACE_ID.to_string(),
                                serde_json::Value::String(trace_id),
                            );
                        }
                        // Not known yet — hold under this request until its trace arrives.
                        None => {
                            let evicted = pending.lock_safe().push(request_id, log_message);
                            if !evicted.is_empty() {
                                self.log_batch.lock_safe().extend(evicted);
                                self.try_spawn_auto_flush();
                            }
                            continue;
                        }
                    }
                }

                // Stamp entity.guid + entity.name for APM mode (same pattern as pre-invoke and shutdown paths).
                if let Some(ref apm_app_arc) = self.apm_app {
                    match apm_app_arc.try_read() {
                        Ok(apm_guard) => {
                            if let Some(ref app) = *apm_guard {
                                let entity_guid = app.get_entity_guid();
                                if !entity_guid.is_empty() {
                                    log_message.attributes.insert(ATTR_ENTITY_GUID.to_string(),
                                        serde_json::Value::String(entity_guid.to_string()));
                                }
                                let entity_name = app.get_app_name();
                                if !entity_name.is_empty() {
                                    log_message.attributes.insert(ATTR_ENTITY_NAME.to_string(),
                                        serde_json::Value::String(entity_name.to_string()));
                                }
                            }
                        }
                        Err(_) => {
                            debug!("process_buffered_logs: entity.guid/entity.name unavailable (apm_app write lock held); log routed without them");
                        }
                    }
                }

                let mut batch = self.log_batch.lock_safe();
                batch.push(log_message);
            }
        }
    }

    pub async fn send_and_clear_batch_simple(&self) -> std::io::Result<()> {
        // FIRST: Try to stamp any remaining pre-invoke logs before final flush
        // This catches logs that arrived early (before context was ready)
        debug!("Final flush: Attempting to process pre-invoke logs one last time");
        self.process_pre_invoke_logs();
        
        // Master check: if all log types are disabled, don't send anything
        if !self.config.extension.send_function_logs
            && !self.config.extension.send_extension_logs
            && !self.config.extension.send_platform_logs {
            debug!("All log types disabled - clearing batch without sending");
            if let Some(mut batch_guard) = self.log_batch.safe_lock() {
                batch_guard.clear();
            }
            return Ok(());
        }

        // Drain all pending auto-flush tasks. Loop in case awaiting a handle causes
        // a new one to be pushed (e.g., overflow chunk triggering another flush).
        // Cap at 10 rounds to surface any future infinite-spawn regression.
        const MAX_DRAIN_ROUNDS: usize = 10;
        let mut round = 0usize;
        loop {
            if round >= MAX_DRAIN_ROUNDS {
                error!("pending_flush_handles drain exceeded {} rounds — possible infinite spawn loop; aborting drain", MAX_DRAIN_ROUNDS);
                break;
            }
            let handle_opt = {
                let mut guard = self.pending_flush_handles.lock_safe();
                guard.take()
            };
            match handle_opt {
                None => break,
                Some(handle) => {
                    debug!("Waiting for pending auto-flush task (round {})", round + 1);
                    let _ = handle.await;
                    round += 1;
                }
            }
        }

        let batch = {
            let mut batch_guard = self.log_batch.lock_safe();
            std::mem::take(&mut *batch_guard)
        };
        
        if batch.is_empty() {
            debug!("No logs in batch to send");
            return Ok(());
        }

        let deduplicated_batch = {
            use std::collections::HashMap;
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};

            // DefaultHasher is acceptable here: the `seen` map is local to this single flush call
            // (not persisted, not cross-version), so hash instability across Rust releases is
            // irrelevant. Collision probability for the 4-field tuple
            // (message, timestamp, _nr.logType, lambda_request_id) over a typical batch of
            // ≤1000 logs is negligible (~batch²/2⁶⁴ ≈ 5×10⁻¹⁴).
            let mut seen = HashMap::new();
            let mut unique_logs = Vec::new();
            let mut duplicate_count = 0;
            
            for log in batch {
                let mut hasher = DefaultHasher::new();
                log.message.hash(&mut hasher);
                log.timestamp.hash(&mut hasher);

                // Include log source type so function/platform/extension logs with the
                // same text and timestamp are never collapsed into one.
                if let Some(log_type) = log.attributes.get("_nr.logType").and_then(|v| v.as_str()) {
                    log_type.hash(&mut hasher);
                }

                // Check nested AWS structure for request_id
                if let Some(aws_value) = log.attributes.get("aws") {
                    if let Some(aws_obj) = aws_value.as_object() {
                        if let Some(request_id_value) = aws_obj.get("lambda_request_id") {
                            if let Some(request_id_str) = request_id_value.as_str() {
                                request_id_str.hash(&mut hasher);
                            }
                        }
                    }
                }

                let log_hash = hasher.finish();
                
                if seen.insert(log_hash, log.timestamp).is_none() {
                    unique_logs.push(log);
                } else {
                    duplicate_count += 1;
                }
            }
            
            if duplicate_count > 0 {
                debug!("Deduplicated {} duplicate log(s) before sending", duplicate_count);
            }
            
            unique_logs
        };

        if deduplicated_batch.is_empty() {
            debug!("All logs were duplicates, nothing to send");
            return Ok(());
        }

        debug!("Final flush: sending {} logs to New Relic", deduplicated_batch.len());

        let client = Arc::clone(&self.newrelic_client);
        let config = Arc::clone(&self.config);
        let context = match self.invocation_context.lock() {
            Ok(guard) => guard.clone(),
            Err(_) => {
                warn!("Invocation context mutex poisoned — cannot flush logs");
                return Ok(());
            }
        };

        // GUARD: Never send logs without ARN - use fallback chain if context ARN is empty
        let effective_arn = if !context.invoked_function_arn.is_empty() {
            context.invoked_function_arn.clone()
        } else {
            let fallback = self.get_best_available_arn();
            if fallback.is_empty() {
                error!(
                    "BLOCKED: Refusing to flush {} logs without ARN (request_id: '{}'). \
                     Neither invocation context nor fallback ARN available.",
                    deduplicated_batch.len(),
                    context.request_id
                );
                // Put logs back in batch so they can be sent later when ARN is available
                if let Ok(mut batch) = self.log_batch.lock() {
                    batch.extend(deduplicated_batch);
                }
                return Ok(());
            }
            // In LMI heartbeat flushes there is no active invocation, so request_id is
            // legitimately empty. Only include it in the message when it carries a value.
            if context.request_id.is_empty() {
                warn!(
                    "Log flush: Using fallback ARN '{}' (heartbeat flush — no active invocation context)",
                    fallback
                );
            } else {
                warn!(
                    "Log flush: Using fallback ARN '{}' (invocation context ARN was empty, request_id: '{}')",
                    fallback, context.request_id
                );
            }
            fallback
        };
        
        const MAX_PAYLOAD_SIZE: usize = 1_000_000; // 1MB
        let mut chunks: Vec<Vec<payload::LogMessage>> = Vec::new();
        let mut current_chunk = Vec::new();
        let mut current_size = 0;
        
        for log in deduplicated_batch {
            let log_size = estimate_log_size(&log);

            if current_size + log_size > MAX_PAYLOAD_SIZE && !current_chunk.is_empty() {
                chunks.push(std::mem::take(&mut current_chunk));
                current_size = 0;
            }
            
            current_chunk.push(log);
            current_size += log_size;
        }
        
        if !current_chunk.is_empty() {
            chunks.push(current_chunk);
        }
        
        if chunks.len() > 1 {
            debug!("Chunking {} logs into {} size-based batches (max 1MB each)", 
                  chunks.iter().map(|c| c.len()).sum::<usize>(), chunks.len());
        }
        
        let mut successful_chunks = 0;
        let request_id = context.request_id.clone();

        // The chunks are independent requests, so they go out together: a burst over the 1 MB
        // chunk size costs one round trip, not one per chunk. Each result is handled afterwards,
        // exactly as before.
        let sends: Vec<BoxedFuture<'_, ChunkOutcome>> = chunks
            .into_iter()
            .map(|chunk| {
                let chunk_len = chunk.len();
                let (client, config, arn) = (&client, &config, &effective_arn);
                Box::pin(async move { (chunk_len, self.try_send_chunk(client, config, chunk, arn).await) })
                    as BoxedFuture<'_, _>
            })
            .collect();
        for (chunk_len, result) in join_all_concurrently(sends).await {
            match result {
                Ok(()) => {
                    successful_chunks += 1;
                },
                Err((e, failed_logs)) => {
                    if failed_logs.is_empty() {
                        error!("Log batch send failed ({} logs), non-retryable — logs dropped: {}", chunk_len, e);
                    } else {
                        warn!("Log batch send failed ({} logs), buffering for next-invoke retry: {}", chunk_len, e);
                        for log_message in failed_logs {
                            let entry = FailedLogEntry {
                                log_type: Self::log_type_from_message(&log_message),
                                log_message,
                                original_request_id: request_id.clone(),
                                retry_count: 0,
                            };
                            self.push_to_failed_buffer(entry);
                        }
                    }
                }
            }
        }

        if successful_chunks > 0 {
            info!("Successfully sent {} log chunks", successful_chunks);
        }

        // Signal any waiter in wait_for_runtime_done_with_grace that the batch drained.
        self.notify_if_drained();

        Ok(())
    }


    async fn try_send_chunk(
        &self,
        client: &NewRelicClient,
        config: &ExtensionConfig,
        chunk: Vec<payload::LogMessage>,
        function_arn: &str,
    ) -> Result<(), (std::io::Error, Vec<payload::LogMessage>)> {
        self.try_send_chunk_recursive(client, config, chunk, function_arn, 0).await
    }

    fn try_send_chunk_recursive<'a>(
        &'a self,
        client: &'a NewRelicClient,
        config: &'a ExtensionConfig,
        chunk: Vec<payload::LogMessage>,
        function_arn: &'a str,
        depth: u8,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), (std::io::Error, Vec<payload::LogMessage>)>> + Send + 'a>> {
        Box::pin(async move {
        use crate::newrelic::client::SendError;

        const MAX_SPLIT_DEPTH: u8 = 4;

        // APM mode (both tiers): one attempt, a failed chunk is carried to the next invoke.
        // Keyed on the mode itself, not on `self.apm_app.is_some()`: the processor is handed an
        // APM handle in every mode (it holds `None` when APM is off), so that check would also be
        // true in serverless mode and turn off the retries that mode relies on.
        let single_attempt = config.new_relic.apm_lambda_mode;
        let sent = if single_attempt {
            client.send_logs_once(config, &chunk, function_arn).await
        } else {
            client.send_logs(config, &chunk, function_arn).await
        };
        match sent {
            Ok(()) => Ok(()),
            Err(e) => {
                let msg = e.to_string();
                match e {
                    SendError::ClientRejected { status } if status == 413 => {
                        if chunk.len() <= 1 {
                            error!("Single log message too large (413) — dropping 1 oversized log");
                            return Err((std::io::Error::new(std::io::ErrorKind::InvalidData, msg), Vec::new()));
                        }
                        if depth >= MAX_SPLIT_DEPTH {
                            error!("413 persists after {} splits ({} logs) — dropping batch", depth, chunk.len());
                            return Err((std::io::Error::new(std::io::ErrorKind::InvalidData, msg), Vec::new()));
                        }
                        let mid = chunk.len() / 2;
                        let (left, right) = chunk.split_at(mid);
                        let left = left.to_vec();
                        let right = right.to_vec();
                        warn!("Payload too large (413) — splitting {} logs into halves and retrying (depth {})", left.len() + right.len(), depth + 1);

                        let mut failed = Vec::new();
                        if let Err((_, f)) = self.try_send_chunk_recursive(client, config, left, function_arn, depth + 1).await {
                            failed.extend(f);
                        }
                        if let Err((_, f)) = self.try_send_chunk_recursive(client, config, right, function_arn, depth + 1).await {
                            failed.extend(f);
                        }
                        if failed.is_empty() {
                            Ok(())
                        } else {
                            Err((std::io::Error::new(std::io::ErrorKind::InvalidData, "413 after split"), failed))
                        }
                    }
                    SendError::ClientRejected { .. } => {
                        error!("Client error (4xx) — logs dropped: {}", msg);
                        Err((std::io::Error::new(std::io::ErrorKind::InvalidData, msg), Vec::new()))
                    }
                    SendError::ServerExhausted { .. } | SendError::Network(_) => {
                        LOG_SEND_FAILURES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        Err((std::io::Error::new(std::io::ErrorKind::Other, msg), chunk))
                    }
                }
            }
        }
        })
    }

    /// Helper method to send logs with proper 1MB chunking
    /// Used by both auto-flush (25 logs) and end-of-request flush
    async fn send_logs_with_chunking(
        client: &Arc<NewRelicClient>,
        config: &Arc<ExtensionConfig>,
        logs: Vec<payload::LogMessage>,
        function_arn: &str,
    ) {
        if logs.is_empty() {
            return;
        }

        const MAX_PAYLOAD_SIZE: usize = 1_000_000; // 1MB
        let mut chunks: Vec<Vec<payload::LogMessage>> = Vec::new();
        let mut current_chunk = Vec::new();
        let mut current_size = 0;

        for log in logs {
            let log_size = estimate_log_size(&log);

            if current_size + log_size > MAX_PAYLOAD_SIZE && !current_chunk.is_empty() {
                chunks.push(std::mem::take(&mut current_chunk));
                current_size = 0;
            }

            current_chunk.push(log);
            current_size += log_size;
        }

        if !current_chunk.is_empty() {
            chunks.push(current_chunk);
        }

        if chunks.len() > 1 {
            debug!("Chunking logs into {} batches (max 1MB each)", chunks.len());
        }

        // At shutdown there is no time to send one chunk after another: send them together.
        let sends: Vec<BoxedFuture<'_, ()>> = chunks
            .into_iter()
            .map(|chunk| {
                Box::pin(async move {
                    let dropped = chunk.len();
                    if let Err(e) = client.send_logs(config, &chunk, function_arn).await {
                        error!("Failed to send log chunk on shutdown — {} logs permanently dropped: {}", dropped, e);
                    }
                }) as BoxedFuture<'_, ()>
            })
            .collect();
        join_all_concurrently(sends).await;
    }

}

#[async_trait]
impl Flush for LogProcessor {
    async fn flush(&self) -> std::io::Result<()> {
        // Fast-path: nothing to do — skip all lock acquisitions and allocations.
        {
            let no_retry = self.invocation_retry_handle.lock_safe().is_none();
            let batch_empty = self.log_batch.lock_safe().is_empty();
            let not_flushing = !self.is_auto_flushing.load(Ordering::Acquire);
            let no_handles = self.pending_flush_handles.lock_safe()
                .as_ref().map_or(true, |h| h.is_finished());
            if no_retry && batch_empty && not_flushing && no_handles {
                return Ok(());
            }
        }

        // Take the handle before the join to avoid holding the Mutex across an await
        let retry_handle = self.invocation_retry_handle.lock_safe().take();

        // Invariant: retry task and main batch send operate on disjoint sets of logs.
        // Retry drains failed_logs_buffer at start_invocation_retry() time (before function runs).
        // Main send drains log_batch at flush() time. No log appears in both.
        let (send_result, _) = tokio::join!(
            self.send_and_clear_batch_simple(),
            async move {
                if let Some(h) = retry_handle {
                    if let Err(e) = h.await {
                        warn!("Invocation retry task panicked or was cancelled: {}", e);
                    }
                }
            }
        );
        send_result
    }
}

#[cfg(test)]
#[path = "processor_tests.rs"]
mod processor_tests;