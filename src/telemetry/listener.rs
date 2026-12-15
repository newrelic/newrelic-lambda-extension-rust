// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::{
    logs::processor::LogProcessor,
    platform::processor::PlatformProcessor,
    agent::batch::{AGENT_BATCH_BUFFER, add_to_batch},
    request::{
        get_agent_buffer, get_request_context, set_pending_report,
        CURRENT_ACTIVE_REQUEST_ID, TELEMETRY_CURRENT_REQUEST_ID,
    },
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{
    io::{Error, Result},
    net::SocketAddr,
    sync::Arc,
    convert::Infallible,
};
use tracing::{debug, error, info, trace, warn};
use hyper::{Request, Response, StatusCode};
use hyper::body::{Incoming, Bytes};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use http_body_util::{BodyExt, Full};
use tokio::net::TcpListener;

/// After a successful standard-mode `platform.report`/agent-payload pairing, trigger
/// an immediate batch send when `NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH` is enabled.
/// Pairing happens here, in this listener's `platform.report` handler, which runs
/// independently of `process_request_concurrently` — so without this the paired
/// payload would just sit in `AGENT_BATCH_BUFFER` until the 3+ threshold or `SHUTDOWN`
/// even with the flag on. (This is a report-side concern only: the flag's primary
/// effect — sending the agent payload itself immediately on arrival — lives in
/// `request::route_payload_to_request_buffer` instead.)
///
/// Reads `newrelic_client`/`config` from `event_loop::SERVERLESS_SEND_CONTEXT` rather
/// than threading them through `setup_telemetry_listener`/`handle_telemetry_request`
/// (which have ~20 test call sites). A no-op (with a one-time debug log) if the context
/// hasn't been set yet — only possible in the brief startup window before `main.rs`
/// populates it, well before any `platform.report` can arrive.
fn maybe_send_immediately_if_blocking_enabled() {
    let Some((client, config, _log_processor)) = crate::event_loop::SERVERLESS_SEND_CONTEXT.get() else {
        debug!("SERVERLESS_SEND_CONTEXT not yet set - skipping immediate-send check");
        return;
    };
    if config.new_relic.synchronous_flush {
        let _ = crate::event_loop::maybe_spawn_batch_send(client.clone(), config.clone());
    }
}

#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct TelemetryRecord {
    pub time: DateTime<Utc>,
    #[serde(rename = "type")]
    pub record_type: String,
    pub record: serde_json::Value,
}

/// Sends one `platform.report` as metrics through the Metric API circuit breaker: while it is
/// open the metrics are buffered for a later retry without a send, otherwise the result is
/// counted. Returns true when the send itself errored and the report should be kept for retry.
pub(crate) async fn send_report_through_breaker(app: &crate::apm::ApmApp, request_id: &str, report_line: &str, arn: &str) -> bool {
    use crate::send::{CircuitBreaker, SendKind, SendOutcome};
    let breaker = &crate::event_loop::DEFAULT_BREAKER;
    let Some(permit) = breaker.allow_send(SendKind::MetricApi) else {
        debug!("APM mode: circuit breaker open - buffering platform.report metrics for request: {}", request_id);
        app.buffer_platform_report_metrics(report_line, arn);
        return false;
    };
    match app.send_platform_report_metrics_outcome(report_line, arn).await {
        Ok(outcome) => {
            match outcome {
                Some(true) => breaker.record_result(SendKind::MetricApi, permit, SendOutcome::Success),
                Some(false) => breaker.record_result(SendKind::MetricApi, permit, SendOutcome::Failure),
                None => breaker.release_probe(SendKind::MetricApi, permit),
            }
            debug!("APM mode: Sent platform.report metrics for request: {}", request_id);
            false
        }
        Err(e) => {
            breaker.release_probe(SendKind::MetricApi, permit);
            warn!("APM mode: Failed to send platform.report metrics for {}: {} - will retry", request_id, e);
            true
        }
    }
}

/// Sends one `platform.report` as metrics. A report that could not be sent (no APM session
/// yet, or the send failed) is stored for a later invoke to retry, exactly as when this ran
/// inline in the handler.
pub(crate) async fn send_platform_report_in_background(request_id: String, report_line: String, arn: String) {
    let app = crate::APM_APP.read().await.clone();
    let failed = if let Some(app) = app {
        send_report_through_breaker(&app, &request_id, &report_line, &arn).await
    } else {
        warn!("APM mode: APM app not ready - storing report for retry");
        true
    };
    if failed {
        set_pending_report(&request_id, report_line);
        debug!("APM mode: Stored failed platform.report for request: {} (will retry later)", request_id);
    }
}

/// When the listener was busy handling recent Telemetry batches: (received, answered). Lambda
/// hands over the next batch only after the previous one is answered, so this separates a
/// delivery that was held up by our own handling from one the platform made late by itself.
static RECENT_BATCHES: once_cell::sync::Lazy<std::sync::Mutex<std::collections::VecDeque<(DateTime<Utc>, DateTime<Utc>)>>> =
    once_cell::sync::Lazy::new(|| std::sync::Mutex::new(std::collections::VecDeque::new()));
const RECENT_BATCHES_KEPT: usize = 16;

fn note_batch_handled(received: DateTime<Utc>, answered: DateTime<Utc>) {
    let mut recent = RECENT_BATCHES.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if recent.len() >= RECENT_BATCHES_KEPT {
        recent.pop_front();
    }
    recent.push_back((received, answered));
}

/// Milliseconds of `[from, to]` during which the listener was handling a batch (batches that
/// overlap count once).
pub(crate) fn busy_ms_within(batches: &[(DateTime<Utc>, DateTime<Utc>)], from: DateTime<Utc>, to: DateTime<Utc>) -> i64 {
    if to <= from {
        return 0;
    }
    let mut clipped: Vec<(DateTime<Utc>, DateTime<Utc>)> = batches
        .iter()
        .map(|&(start, end)| (start.max(from), end.min(to)))
        .filter(|(start, end)| start < end)
        .collect();
    clipped.sort();
    let mut busy = 0;
    let mut covered_to: Option<DateTime<Utc>> = None;
    for (start, end) in clipped {
        let begin = covered_to.map_or(start, |c| start.max(c));
        if end > begin {
            busy += (end - begin).num_milliseconds();
            covered_to = Some(end);
        }
    }
    busy
}

fn busy_with_earlier_batches_ms(from: DateTime<Utc>, to: DateTime<Utc>) -> i64 {
    let recent: Vec<_> = RECENT_BATCHES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .copied()
        .collect();
    busy_ms_within(&recent, from, to)
}


/// Fixed Telemetry API listener port. A stable destination makes Lambda report "Already
/// subscribed" after a timeout-triggered extension restart in the same sandbox, instead of
/// treating it as a new subscription and replaying earlier telemetry (duplicate logs).
/// 9001 is reserved by Lambda.
const DEFAULT_TELEMETRY_PORT: u16 = 4243;
const LAMBDA_RESERVED_PORT: u16 = 9001;
/// Lambda rejects telemetry destinations on ports up to 1024 ("URI cannot use privileged port").
const MAX_PRIVILEGED_PORT: u16 = 1024;
const PORT_SEARCH_LIMIT: u16 = 10;

/// Port from `NEW_RELIC_EXTENSION_TELEMETRY_PORT`, falling back to the default if unset, invalid or reserved.
pub(crate) fn telemetry_port() -> u16 {
    match std::env::var("NEW_RELIC_EXTENSION_TELEMETRY_PORT") {
        Ok(v) => match v.parse::<u16>() {
            Ok(p) if p > MAX_PRIVILEGED_PORT && p != LAMBDA_RESERVED_PORT => p,
            _ => {
                error!("Invalid NEW_RELIC_EXTENSION_TELEMETRY_PORT '{:.16}' (must be a number above {} and not {}), using {}", v, MAX_PRIVILEGED_PORT, LAMBDA_RESERVED_PORT, DEFAULT_TELEMETRY_PORT);
                DEFAULT_TELEMETRY_PORT
            }
        },
        Err(_) => DEFAULT_TELEMETRY_PORT,
    }
}

/// Starts the telemetry listener on an OS-assigned port (used by tests, which run in parallel).
#[cfg(test)]
pub(crate) async fn setup_telemetry_listener(
    log_processor: Arc<LogProcessor>,
    platform_processor: Arc<PlatformProcessor>,
    is_apm_mode: bool,
    is_lmi: bool,
) -> Result<SocketAddr> {
    setup_telemetry_listener_on_port(0, log_processor, platform_processor, is_apm_mode, is_lmi).await
}

/// Fixed order, so a restart picks the same port again and the subscription destination stays stable.
pub(crate) fn candidate_ports(start: u16) -> Vec<u16> {
    if start == 0 {
        return vec![0];
    }
    (start..=start.saturating_add(PORT_SEARCH_LIMIT - 1))
        .filter(|p| *p != LAMBDA_RESERVED_PORT)
        .collect()
}

/// A fallback port may replay earlier telemetry once (duplicates); the extension keeps working.
pub(crate) async fn bind_first_available(ports: &[u16]) -> Result<TcpListener> {
    let mut last_err = None;
    for (index, &port) in ports.iter().enumerate() {
        match TcpListener::bind(("0.0.0.0", port)).await {
            Ok(listener) => {
                if index > 0 {
                    let first = ports[0];
                    warn!("Telemetry port {first} is unavailable; listening on {port} instead. Earlier telemetry may be re-sent once.");
                }
                return Ok(listener);
            }
            Err(e) => {
                debug!("Cannot bind telemetry port {}: {}", port, e);
                last_err = Some(e);
            }
        }
    }
    let e = last_err.unwrap_or_else(|| Error::new(std::io::ErrorKind::InvalidInput, "no telemetry ports to try"));
    let tried = ports.iter().map(u16::to_string).collect::<Vec<_>>().join(", ");
    Err(Error::new(e.kind(), format!("cannot bind any telemetry port (tried {tried}): {e}")))
}

/// Starts the listener on the configured port for this deployment; `None` means degraded mode.
pub(crate) async fn start_listener_for_config(
    config: &crate::config::ExtensionConfig,
    log_processor: Arc<LogProcessor>,
    platform_processor: Arc<PlatformProcessor>,
) -> Option<SocketAddr> {
    start_listener_or_degrade(
        telemetry_port(),
        log_processor,
        platform_processor,
        config.new_relic.apm_lambda_mode,
        config.deployment.is_lmi(),
    )
    .await
}

/// Degraded mode (no port bound): no logs or platform data, agent payloads are still sent.
pub(crate) async fn start_listener_or_degrade(
    port: u16,
    log_processor: Arc<LogProcessor>,
    platform_processor: Arc<PlatformProcessor>,
    is_apm_mode: bool,
    is_lmi: bool,
) -> Option<SocketAddr> {
    match setup_telemetry_listener_on_port(port, log_processor, platform_processor, is_apm_mode, is_lmi).await {
        Ok(addr) => Some(addr),
        Err(e) => {
            crate::request::degrade_telemetry_api(e);
            None
        }
    }
}

/// Serves telemetry records on the first free port of `candidate_ports(port)`.
/// tokio's `TcpListener::bind` sets `SO_REUSEADDR` on Unix, so a quick restart can rebind.
pub(crate) async fn setup_telemetry_listener_on_port(
    port: u16,
    log_processor: Arc<LogProcessor>,
    platform_processor: Arc<PlatformProcessor>,
    is_apm_mode: bool,
    is_lmi: bool,
) -> Result<SocketAddr> {
    let listener = bind_first_available(&candidate_ports(port)).await?;
    let local_addr = listener.local_addr()?;

    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    let log_processor = log_processor.clone();
                    let platform_processor = platform_processor.clone();
                    let is_apm_mode_clone = is_apm_mode;
                    let is_lmi_clone = is_lmi;

                    tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let service = service_fn(move |req| {
                            handle_telemetry_request(
                                req,
                                log_processor.clone(),
                                platform_processor.clone(),
                                is_apm_mode_clone,
                                is_lmi_clone,
                            )
                        });
                        
                        if let Err(e) = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .await 
                        {
                            error!("Error serving connection: {}", e);
                        }
                    });
                }
                Err(e) => {
                    error!("Failed to accept connection: {}", e);
                }
            }
        }
    });

    debug!("Telemetry listener started on {}", local_addr);
    Ok(local_addr)
}

/// Handles an incoming HTTP request for the telemetry listener.
async fn handle_telemetry_request(
    req: Request<Incoming>,
    log_processor: Arc<LogProcessor>,
    platform_processor: Arc<PlatformProcessor>,
    is_apm_mode: bool,
    is_lmi: bool,
) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
    let received = Utc::now();
    let response = handle_telemetry_batch(req, log_processor, platform_processor, is_apm_mode, is_lmi, received).await;
    note_batch_handled(received, Utc::now());
    response
}

async fn handle_telemetry_batch(
    req: Request<Incoming>,
    log_processor: Arc<LogProcessor>,
    platform_processor: Arc<PlatformProcessor>,
    is_apm_mode: bool,
    is_lmi: bool,
    batch_received: DateTime<Utc>,
) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
    let body_bytes = match req.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(_) => {
            return Ok(simple_response(StatusCode::BAD_REQUEST, "Failed to read body"))
        }
    };
    
    let body_str = String::from_utf8(body_bytes.to_vec()).unwrap_or_default();

    match serde_json::from_str::<Vec<TelemetryRecord>>(&body_str) {
        Ok(records) => {
            // For the runtimeDone timing log: how long this batch had been in our hands, and
            // how many records it carried, by the time we got to runtimeDone.
            let batch_started = std::time::Instant::now();
            let batch_len = records.len();
            let mut function_completed = false;
            let mut function_count = 0;
            let mut extension_count = 0;
            let mut platform_count = 0;

            for record in records {
                match record.record_type.as_str() {
                    "platform.start" => {
                        // Update TELEMETRY_CURRENT_REQUEST_ID - this is the SOURCE OF TRUTH
                        // for stamping function/extension logs with the correct request_id.
                        // platform.start always arrives BEFORE function logs for that request,
                        // so this ensures late logs from request_A don't get stamped with request_B.
                        if let Some(request_id_value) = record.record.get("requestId") {
                            if let Some(request_id_str) = request_id_value.as_str() {
                                if let Ok(mut telemetry_req) = TELEMETRY_CURRENT_REQUEST_ID.lock() {
                                    *telemetry_req = Some(request_id_str.to_string());
                                }
                                // LMI: INVOKE never arrives, so set the active request and buffer slot
                                // here. In normal APM mode INVOKE already did this — no-op.
                                if is_apm_mode {
                                    if let Ok(mut active) = CURRENT_ACTIVE_REQUEST_ID.lock() {
                                        *active = Some(request_id_str.to_string());
                                    }
                                    crate::request::ensure_lmi_request_slot(request_id_str);
                                }
                                debug!("platform.start: Updated telemetry request_id to: {}", request_id_str);
                            }
                        }
                        platform_processor.process_record(record);
                    }
                    "function" => {
                        function_count += 1;
                        log_processor.process_record(record).await;
                    }
                    "extension" => {
                        extension_count += 1;
                        log_processor.process_record(record).await;
                    }
                    "platform.runtimeDone" => {
                        if let Some(request_id_value) = record.record.get("requestId") {
                            if let Some(request_id_str) = request_id_value.as_str() {
                                info!(
                                    "runtimeDone timeline: request={} platform_stamp={} batch_received={} stamp_to_received_ms={} listener_busy_in_that_time_ms={} lambda_handler_ms={} records_in_batch={}",
                                    request_id_str,
                                    record.time.format("%H:%M:%S%.3f"),
                                    batch_received.format("%H:%M:%S%.3f"),
                                    (batch_received - record.time).num_milliseconds(),
                                    busy_with_earlier_batches_ms(record.time, batch_received),
                                    record
                                        .record
                                        .get("metrics")
                                        .and_then(|m| m.get("durationMs"))
                                        .and_then(serde_json::Value::as_f64)
                                        .map_or_else(|| "n/a".to_string(), |ms| format!("{ms:.1}")),
                                    batch_len,
                                );
                                debug!(
                                    "platform.runtimeDone received for request: {} (platform stamped it {}ms ago; {} record(s) in this batch, {}ms spent on the batch before this record; Lambda handler time: {})",
                                    request_id_str,
                                    (Utc::now() - record.time).num_milliseconds(),
                                    batch_len,
                                    batch_started.elapsed().as_millis(),
                                    record
                                        .record
                                        .get("metrics")
                                        .and_then(|m| m.get("durationMs"))
                                        .and_then(serde_json::Value::as_f64)
                                        .map_or_else(|| "n/a".to_string(), |ms| format!("{ms:.1}ms")),
                                );
                                // Wakes the event loop's end-of-invocation flush waiter AND
                                // records the firing timestamp (on RequestData if it exists
                                // yet, else in PREFIRED_RUNTIME_DONE for
                                // create_request_processing_state() to pick up) — single
                                // call site so the timestamp is never recorded on one path
                                // but not the other.
                                let duration_ms = record
                                    .record
                                    .get("metrics")
                                    .and_then(|m| m.get("durationMs"))
                                    .and_then(serde_json::Value::as_f64);
                                crate::request::record_runtime_done_status(
                                    request_id_str,
                                    record.record.get("status").and_then(serde_json::Value::as_str),
                                );
                                crate::request::record_runtime_done_with_duration(request_id_str, duration_ms);
                            }
                        }
                        platform_processor.process_record(record);
                        function_completed = true;
                    }
                    "platform.report" => {
                        if let Some(request_id_value) = record.record.get("requestId") {
                            if let Some(request_id_str) = request_id_value.as_str() {
                                if let Some(report_line) = platform_processor.convert_platform_report_to_log_line(&record) {

                                    if is_apm_mode && !is_lmi && crate::event_loop::reports_ride_the_batch() {
                                        // High tier: never send here. This handler answers Lambda's
                                        // delivery request only when it returns, so a slow send would
                                        // hold back the next batch of events (runtimeDone with it).
                                        // The next INVOKE's batch sends the report.
                                        crate::event_loop::stash_platform_report(request_id_str, report_line);
                                        debug!("APM mode (high): platform.report for {} kept for the next batch", request_id_str);
                                    } else if is_apm_mode && !is_lmi {
                                        // Default tier: send in the background. Awaiting the Metric API
                                        // here would hold this handler, and with it the next batch of
                                        // events (runtimeDone), for a whole round trip. The invocation
                                        // waits for the send before /next instead.
                                        let current_arn = crate::get_global_fallback_arn();
                                        crate::event_loop::track_report_send(tokio::spawn(
                                            send_platform_report_in_background(
                                                request_id_str.to_string(),
                                                report_line,
                                                current_arn,
                                            ),
                                        ));
                                    } else if is_apm_mode {
                                        // APM MODE: Send platform.report as metrics immediately, NO matching with agent payloads
                                        let apm_app_read = crate::APM_APP.read().await;
                                        let current_arn = crate::get_global_fallback_arn();
                                        let send_failed = if let Some(ref app) = *apm_app_read {
                                            let failed = if let Err(e) = app.send_platform_report_metrics(&report_line, &current_arn).await {
                                                warn!("APM mode: Failed to send platform.report metrics for {}: {} - will retry", request_id_str, e);
                                                true
                                            } else {
                                                debug!("APM mode: Sent platform.report metrics for request: {}", request_id_str);
                                                false
                                            };
                                            // LMI: platform.runtimeDone never fires under LMI, so drain
                                            // this request's agent buffer now that the invocation has
                                            // ended. Also rebinds stale run_id failures to the live session.
                                            if is_lmi {
                                                drain_lmi_request_on_report(request_id_str, app).await;
                                            }
                                            failed
                                        } else {
                                            warn!("APM mode: APM app not ready - storing report for retry");
                                            true
                                        };

                                        if send_failed {
                                            set_pending_report(request_id_str, report_line);
                                            debug!("APM mode: Stored failed platform.report for request: {} (will retry later)", request_id_str);
                                        }
                                        // In APM mode, platform.report and agent payloads are INDEPENDENT
                                        // Agent payloads go directly to APM collector when run_id is available
                                    } else {
                                        // STANDARD MODE: Match platform.report with agent payloads for batching
                                        // platform.report may arrive in same or next invocation (after freeze/thaw)
                                        if let Some(mut batch_item) = AGENT_BATCH_BUFFER.get_mut(request_id_str) {
                                            batch_item.report_line = Some(report_line);
                                            debug!("Serverless mode: Matched platform.report with batched agent for request: {}", request_id_str);
                                            drop(batch_item);
                                            maybe_send_immediately_if_blocking_enabled();
                                        }
                                        else if let Some(buffer) = get_agent_buffer(request_id_str) {
                                            let arn = get_request_context(request_id_str)
                                                .and_then(|ctx_ref| {
                                                    ctx_ref.lock()
                                                        .ok()
                                                        .map(|ctx| ctx.invoked_function_arn.clone())
                                                        .filter(|arn| !arn.is_empty())
                                                })
                                                .unwrap_or_else(crate::get_global_fallback_arn);
                                            // Take ownership of the payloads and drop the
                                            // buffer lock BEFORE any await (trace extraction is
                                            // async; holding a std Mutex across await is unsound).
                                            let payloads: Vec<Vec<u8>> = match buffer.lock() {
                                                Ok(mut g) => std::mem::take(&mut *g),
                                                Err(_) => Vec::new(),
                                            };
                                            let batched = if payloads.is_empty() {
                                                false
                                            } else {
                                                debug!("Serverless mode: Found agent payload in buffer for platform.report: {} - adding to batch", request_id_str);
                                                for payload_bytes in payloads {
                                                    // Extract this payload's trace.id and stamp + flush the
                                                    // request's held logs before batching (serverless: the
                                                    // listener is the common pairing path).
                                                    if log_processor.is_trace_collection_enabled() {
                                                        if let Ok(Some(trace_id)) =
                                                            crate::trace::extract_trace_id_from_payload(&payload_bytes)
                                                        {
                                                            let _ = log_processor
                                                                .on_trace_id_extracted(request_id_str, &trace_id)
                                                                .await;
                                                        }
                                                    }
                                                    add_to_batch(
                                                        request_id_str.to_string(),
                                                        payload_bytes,
                                                        Some(report_line.clone()),
                                                        arn.clone(),
                                                    );
                                                }
                                                true
                                            };

                                            if batched {
                                                debug!("Serverless mode: Cleared agent buffer for request {} after matching with report", request_id_str);
                                                maybe_send_immediately_if_blocking_enabled();
                                            } else {
                                                set_pending_report(request_id_str, report_line);
                                                debug!("Serverless mode: Stored platform.report for request: {} (will be matched with agent payload)", request_id_str);
                                            }
                                        }
                                        else {
                                            set_pending_report(request_id_str, report_line);
                                            debug!("Serverless mode: Stored platform.report for request: {} (will be matched with agent payload)", request_id_str);
                                        }
                                    }
                                }
                            }
                        }
                        platform_processor.process_record(record);
                        function_completed = true;
                    }
                    "platform.end" => {
                        platform_processor.process_record(record);
                        function_completed = true;
                    }
                    "platform.initStart" => {
                        // `instanceId` on `platform.initStart` is documented generically
                        // (optional on every `platform.initStart`, NOT LMI-exclusive), but
                        // what it MEANS differs by deployment context — gate on `is_lmi`
                        // (DeploymentContext), never on field presence alone:
                        //   - LMI: `instanceId` is the managed-instance host id (+
                        //     `instanceMaxMemory`). See src/telemetry/managed_instance.rs.
                        //   - Standard Lambda: live traffic showed the SAME field, when
                        //     present, holds the CloudWatch log-stream name for this
                        //     execution environment instead — best-effort, AWS
                        //     implementation detail, not a documented guarantee. See
                        //     src/telemetry/normal_log_stream.rs.
                        // Captured once per cold start into the relevant global static,
                        // then read by every outbound attribute composer.
                        if is_lmi {
                            if let Some(meta) =
                                crate::telemetry::managed_instance::extract_managed_instance_metadata(&record.record)
                            {
                                let mut guard =
                                    crate::telemetry::managed_instance::MANAGED_INSTANCE_METADATA
                                        .write()
                                        .await;
                                debug!(
                                    "Captured managed-instance metadata: instance_id={} instance_max_memory={:?}",
                                    meta.instance_id, meta.instance_max_memory
                                );
                                *guard = Some(meta);
                            }
                        } else if let Some(instance_id) = record
                            .record
                            .get("instanceId")
                            .and_then(|v| v.as_str())
                            .filter(|s| !s.is_empty())
                        {
                            let mut guard =
                                crate::telemetry::normal_log_stream::NORMAL_LAMBDA_LOG_STREAM
                                    .write()
                                    .await;
                            debug!("Captured best-effort log stream from initStart: {}", instance_id);
                            *guard = Some(instance_id.to_string());
                        }
                        // Existing log-emission path stays the source of truth
                        // for surfacing platform.initStart as a log entry.
                        platform_processor.process_record(record);
                    }
                    "platform.initReport" => {
                        // Fires only on cold start (never on warm invocations).
                        // On LMI, INVOKE is never delivered, so this is the only reliable
                        // cold-start signal. Set LMI_COLD_START_SEEN so the heartbeat can
                        // fire version-detail tagging exactly once.
                        if is_lmi {
                            crate::LMI_COLD_START_SEEN.store(true, std::sync::atomic::Ordering::Relaxed);
                            debug!("LMI: platform.initReport received — cold start detected, version tagging eligible");
                        }
                        platform_processor.process_record(record);
                    }
                    _ => {
                        platform_count += 1;
                        platform_processor.process_record(record);
                    }
                }
            }
            
            if function_count > 0 || extension_count > 0 || platform_count > 0 {
                let is_cold_start = !crate::IS_WARM_START.load(std::sync::atomic::Ordering::Relaxed);
                if is_cold_start && function_count > 0 {
                    debug!("COLD START: Successfully received {} function logs via telemetry API!", function_count);
                }
               
            } else {
                debug!("No telemetry records processed in this batch");
            }
            
            if function_completed {
                trace!("Function execution completed - telemetry accumulated for main loop flush");
            }
        }
        Err(e) => {
            error!("Failed to parse telemetry records: {}", e);

        }
    }

    Ok(simple_response(StatusCode::OK, "OK"))
}

/// A plain-text response. `Response::builder()` only fails on an invalid status/header, which a
/// constant never is; the fallback keeps even that case from panicking.
fn simple_response(status: StatusCode, body: &'static str) -> Response<Full<Bytes>> {
    Response::builder().status(status).body(Full::new(Bytes::from(body))).unwrap_or_else(|_| Response::new(Full::new(Bytes::from(body))))
}

/// Drain all buffered agent payloads for `request_id` and retry any previously-failed
/// telemetry with the live `run_id`/`collector_host`.
///
/// Called on `platform.report` under LMI because `platform.runtimeDone` is never
/// delivered in that context (AWS only sends `platform.report` + `SHUTDOWN`).
/// Without this drain the per-request buffers stay full until the next heartbeat flush.
///
/// The caller must already hold a reference to `app` from `APM_APP.read()`.
async fn drain_lmi_request_on_report(request_id: &str, app: &crate::apm::ApmApp) {
    let payloads = match crate::request::get_agent_buffer(request_id) {
        Some(buffer_arc) => match buffer_arc.lock() {
            Ok(mut guard) => std::mem::take(&mut *guard),
            Err(_) => {
                warn!("LMI drain: failed to lock agent buffer for request {}", request_id);
                return;
            }
        },
        None => {
            debug!("LMI drain: no agent buffer slot for request {}", request_id);
            return;
        }
    };

    if !payloads.is_empty() {
        debug!("LMI drain: processing {} buffered payload(s) for request {}", payloads.len(), request_id);
        for payload in payloads {
            if let Err(e) = app.process_agent_payload(payload, request_id).await {
                // Payload is now in FAILED_TELEMETRY_BUFFER; retry below will rebind it
                // to the live run_id so it doesn't fail forever on a stale session.
                warn!("LMI drain: payload send failed for request {}: {}", request_id, e);
            }
        }
    }

    // Rebind any previously-failed telemetry (from prior reconnects) to the
    // current live run_id and collector_host so stale-session items don't sit
    // in the buffer indefinitely.
    crate::apm::telemetry_buffer::retry_buffered_telemetry(
        &app.client,
        &app.license_key,
        Some(&app.run_id),
        Some(&app.collector_host),
    )
    .await;
}
