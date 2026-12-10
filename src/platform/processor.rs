// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::sync_util::LockExt;
use crate::{
    config::deployment::DeploymentContext,
    config::ExtensionConfig,
    context::InvocationContext,
    newrelic::{client::NewRelicClient, flush::Flush},
    telemetry::listener::TelemetryRecord,
};
use async_trait::async_trait;
use std::{
    io::Result,
    sync::{Arc, Mutex},
};
use tracing::debug;

/// Normalize platform.initStart runtime version ("nodejs:18.v98" -> "nodejs18.x")
pub(crate) fn normalize_platform_runtime_version(runtime_version: &str) -> String {
    if let Some((runtime_name, version_part)) = runtime_version.split_once(':') {
        let major_version = version_part.split('.').next().unwrap_or(version_part);

        if runtime_name == "nodejs" {
            format!("{}{}.x", runtime_name, major_version)
        } else {
            format!(
                "{}{}",
                runtime_name,
                version_part
                    .split('.')
                    .take(2)
                    .collect::<Vec<_>>()
                    .join(".")
            )
        }
    } else {
        runtime_version.to_string()
    }
}

/// The PlatformProcessor is responsible for handling all platform-related telemetry events.
#[derive(Debug)]
pub struct PlatformProcessor {
    log_processor: Arc<crate::logs::processor::LogProcessor>,
    newrelic_client: Arc<NewRelicClient>,
    config: Arc<ExtensionConfig>,
    invocation_context: Arc<Mutex<InvocationContext>>,
}

impl PlatformProcessor {
    pub fn new(
        newrelic_client: Arc<NewRelicClient>,
        config: Arc<ExtensionConfig>,
        invocation_context: Arc<Mutex<InvocationContext>>,
        log_processor: Arc<crate::logs::processor::LogProcessor>,
    ) -> Self {
        Self {
            log_processor,
            newrelic_client,
            config,
            invocation_context,
        }
    }

    pub fn process_record(&self, record: TelemetryRecord) {
        let (message, level) = self.create_platform_log_message(&record);

        // Store platform metrics for error synthesis (timeout/fault detection)
        if record.record_type == "platform.report" {
            if let Some(request_id) = record.record.get("requestId").and_then(|v| v.as_str()) {
                if let Some(metrics) = record.record.get("metrics") {
                    let duration_ms = metrics.get("durationMs").and_then(|v| v.as_f64());
                    let memory_size_mb = metrics.get("memorySizeMB").and_then(|v| v.as_u64());
                    let max_memory_used_mb =
                        metrics.get("maxMemoryUsedMB").and_then(|v| v.as_u64());

                    crate::error_synthesis::store_platform_metrics(
                        request_id.to_string(),
                        duration_ms,
                        memory_size_mb,
                        max_memory_used_mb,
                    );
                }
            }
        }

        // Check for platform errors (from platform events with error/failure/timeout status)
        // These events have errorType field: platform.initReport, platform.initRuntimeDone,
        // platform.runtimeDone, platform.restoreRuntimeDone, platform.restoreReport
        self.check_and_send_platform_errors(&record);

        // Create log message from platform event and add to log batch
        let timestamp = record.time.timestamp_millis();

        let mut attributes = serde_json::Map::new();
        attributes.insert(
            "plugin".to_string(),
            serde_json::json!({
                "type": "lambda-extension",
                "version": crate::EXTENSION_VERSION.to_string()
            }),
        );
        attributes.insert("log_type".to_string(), serde_json::json!("platform"));
        // _nr.logType is the internal key used by LogProcessor::log_type_from_message for
        // eviction priority in failed_logs_buffer (Platform < Function) and by the dedup hash.
        // Without it, failed platform logs are misclassified as Function and never evicted.
        attributes.insert("_nr.logType".to_string(), serde_json::json!("platform"));
        // newrelic.source is required by the NR Logs API ingest endpoint.
        attributes.insert("newrelic.source".to_string(), serde_json::json!("api.logs"));
        attributes.insert("level".to_string(), serde_json::json!(level));
        attributes.insert(
            "platform_event_type".to_string(),
            serde_json::json!(record.record_type),
        );

        let log_message = crate::newrelic::payload::LogMessage {
            timestamp,
            message,
            attributes,
        };

        let platform_type_allowed = self.config.extension.platform_log_filter.is_empty()
            || self
                .config
                .extension
                .platform_log_filter
                .contains(&record.record_type.to_lowercase());

        if self.config.extension.send_platform_logs && platform_type_allowed {
            // Stamp AWS attributes (request_id, ARN) before adding to batch.
            // This prevents logs from being requeued with wrong request_id.
            // platform.* records carry `requestId`; pass it so LMI correlates per-record
            // (ignored on Normal Lambda, which stamps from the current-invocation context).
            let per_record_request_id = self.extract_request_id_from_record(&record);
            let stamped_log = self
                .log_processor
                .apply_current_invocation_metadata(log_message, per_record_request_id.as_deref());
            self.log_processor.add_log_to_batch(stamped_log);
        }
    }

    pub(crate) fn create_platform_log_message(&self, record: &TelemetryRecord) -> (String, String) {
        match record.record_type.as_str() {
            "platform.report" => {
                if let Some(report_line) = self.convert_platform_report_to_log_line(record) {
                    (report_line, "INFO".to_string())
                } else {
                    (
                        "REPORT formatting failed - missing required fields".to_string(),
                        "WARN".to_string(),
                    )
                }
            }
            "platform.initStart" => {
                let init_type = record
                    .record
                    .get("initializationType")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let runtime_version = record
                    .record
                    .get("runtimeVersion")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let phase = record
                    .record
                    .get("phase")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");

                // Capture runtime version and normalize to AWS standard format
                // platform.initStart format: "nodejs:18.v98" -> normalize to "nodejs18.x"
                // platform.initStart format: "python:3.13" -> normalize to "python3.13"
                if runtime_version != "unknown" {
                    let normalized_version = normalize_platform_runtime_version(runtime_version);
                    crate::version::VersionInfo::set_runtime_version(normalized_version);
                }

                (
                    format!(
                        "INIT START RequestId: {} Type: {} Runtime: {} Phase: {}",
                        self.extract_request_id_from_record(record)
                            .unwrap_or_else(|| "unknown".to_string()),
                        init_type,
                        runtime_version,
                        phase
                    ),
                    "INFO".to_string(),
                )
            }
            "platform.initRuntimeDone" => {
                let init_type = record
                    .record
                    .get("initializationType")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let phase = record
                    .record
                    .get("phase")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let status = record
                    .record
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");

                (
                    format!(
                        "INIT RUNTIME DONE RequestId: {} Type: {} Phase: {} Status: {}",
                        self.extract_request_id_from_record(record)
                            .unwrap_or_else(|| "unknown".to_string()),
                        init_type,
                        phase,
                        status
                    ),
                    "INFO".to_string(),
                )
            }
            "platform.initReport" => {
                let init_type = record
                    .record
                    .get("initializationType")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let phase = record
                    .record
                    .get("phase")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let metrics = record.record.get("metrics");

                let duration_info = if let Some(metrics) = metrics {
                    let duration = metrics
                        .get("durationMs")
                        .and_then(|v| v.as_f64())
                        .unwrap_or(0.0);
                    format!(" Duration: {:.2} ms", duration)
                } else {
                    "".to_string()
                };

                (
                    format!(
                        "INIT REPORT RequestId: {} Type: {} Phase: {}{}",
                        self.extract_request_id_from_record(record)
                            .unwrap_or_else(|| "unknown".to_string()),
                        init_type,
                        phase,
                        duration_info
                    ),
                    "INFO".to_string(),
                )
            }
            "platform.start" => {
                let request_id = self
                    .extract_request_id_from_record(record)
                    .unwrap_or_else(|| "unknown".to_string());
                (
                    format!("START RequestId: {}", request_id),
                    "INFO".to_string(),
                )
            }
            "platform.end" => {
                let request_id = self
                    .extract_request_id_from_record(record)
                    .unwrap_or_else(|| "unknown".to_string());
                (format!("END RequestId: {}", request_id), "INFO".to_string())
            }
            "platform.runtimeDone" => {
                let request_id = self
                    .extract_request_id_from_record(record)
                    .unwrap_or_else(|| "unknown".to_string());
                let status = record
                    .record
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");

                (
                    format!("RUNTIME DONE RequestId: {} Status: {}", request_id, status),
                    "INFO".to_string(),
                )
            }
            _ => {
                let request_id = self
                    .extract_request_id_from_record(record)
                    .unwrap_or_else(|| "unknown".to_string());
                (
                    format!(
                        "PLATFORM EVENT {} RequestId: {} Data: {}",
                        record.record_type.to_uppercase(),
                        request_id,
                        serde_json::to_string(&record.record).unwrap_or_else(|_| "{}".to_string())
                    ),
                    "INFO".to_string(),
                )
            }
        }
    }

    pub fn convert_platform_report_to_log_line(&self, record: &TelemetryRecord) -> Option<String> {
        let request_id = record.record.get("requestId")?.as_str()?;
        let metrics = record.record.get("metrics")?;

        let duration_ms = metrics.get("durationMs")?.as_f64()?;

        let init_duration_part =
            if let Some(init_duration) = metrics.get("initDurationMs").and_then(|v| v.as_f64()) {
                format!("\tInit Duration: {:.2} ms", init_duration)
            } else {
                String::new()
            };

        // Type-driven so Standard Lambda is provably untouched (LMI_SUPPORT.md §6).
        match self.config.deployment {
            // Normal Lambda: platform.report always carries the full metric set —
            // keep the original strict behavior verbatim (all fields required).
            DeploymentContext::Normal { .. } => {
                let billed_duration_ms = metrics.get("billedDurationMs")?.as_u64()?;
                let memory_size_mb = metrics.get("memorySizeMB")?.as_u64()?;
                let max_memory_used_mb = metrics.get("maxMemoryUsedMB")?.as_u64()?;
                Some(format!(
                    "REPORT RequestId: {}\tDuration: {:.2} ms\tBilled Duration: {} ms\tMemory Size: {} MB\tMax Memory Used: {} MB{}",
                    request_id, duration_ms, billed_duration_ms, memory_size_mb, max_memory_used_mb, init_duration_part
                ))
            }
            // LMI: AWS strips billedDurationMs / memorySizeMB / maxMemoryUsedMB
            // ("not applicable in the concurrent execution environment"). Require only
            // durationMs and append whatever else is present, so the report still yields
            // a REPORT line instead of being dropped as "missing required fields".
            DeploymentContext::Lmi => {
                let mut line = format!(
                    "REPORT RequestId: {}\tDuration: {:.2} ms",
                    request_id, duration_ms
                );
                if let Some(billed_duration_ms) =
                    metrics.get("billedDurationMs").and_then(|v| v.as_u64())
                {
                    line.push_str(&format!("\tBilled Duration: {} ms", billed_duration_ms));
                }
                if let Some(memory_size_mb) = metrics.get("memorySizeMB").and_then(|v| v.as_u64()) {
                    line.push_str(&format!("\tMemory Size: {} MB", memory_size_mb));
                }
                if let Some(max_memory_used_mb) =
                    metrics.get("maxMemoryUsedMB").and_then(|v| v.as_u64())
                {
                    line.push_str(&format!("\tMax Memory Used: {} MB", max_memory_used_mb));
                }
                line.push_str(&init_duration_part);
                Some(line)
            }
        }
    }

    fn extract_request_id_from_record(&self, record: &TelemetryRecord) -> Option<String> {
        record.record.get("requestId")?.as_str().map(String::from)
    }

    /// Check platform events for errors and send to telemetry endpoint
    /// Platform events that can have errors: platform.initReport, platform.initRuntimeDone,
    /// platform.runtimeDone, platform.restoreRuntimeDone, platform.restoreReport
    /// Maps a Telemetry API `status` field to the extension's Lambda error class.
    ///
    /// "failure" must resolve to the same class ("LambdaPlatformFault") as
    /// `error_synthesis::send_platform_fault_error` (the SHUTDOWN-reason-based
    /// path in non-APM mode) — both funnel into `send_lambda_error`'s `SENT_ERRORS`
    /// de-dup, keyed by `(request_id, error_type)`. Matching class names is what
    /// lets this path act as a fallback (still sends if the SHUTDOWN-based send
    /// never happens) without double-sending when both fire for the same request,
    /// exactly like "timeout" already does.
    pub(crate) fn lambda_error_type_for_status(status: Option<&str>) -> &'static str {
        match status {
            Some("timeout") => "LambdaTimeout",
            Some("failure") => "LambdaPlatformFault",
            Some("error") => "LambdaError",
            _ => "LambdaError",
        }
    }

    fn check_and_send_platform_errors(&self, record: &TelemetryRecord) {
        // In APM mode, `event_loop::send_error_for_shutdown_reason` is the
        // authoritative signal for timeout/platform-fault/unknown-shutdown errors —
        // it fires on the actual SHUTDOWN runtime event and is the only path that
        // honors NEW_RELIC_EXTENSION_IGNORE_ERRORS/EXPECTED_ERRORS. Without this
        // guard, this Telemetry-API-status-based path would independently
        // synthesize and send a second (ungated) `platform.error` log entry for the
        // same failure, duplicating the signal New Relic receives. Non-APM
        // (serverless) mode has no such shutdown-reason path, so this stays the
        // only synthesis mechanism there.
        if self.config.new_relic.apm_lambda_mode {
            return;
        }

        // Check if this event type can have errors
        let event_type = record.record_type.as_str();
        let can_have_errors = matches!(
            event_type,
            "platform.initReport"
                | "platform.initRuntimeDone"
                | "platform.runtimeDone"
                | "platform.restoreRuntimeDone"
                | "platform.restoreReport"
        );

        if !can_have_errors {
            return;
        }

        // Check status field - should be error, failure, or timeout
        let status = record.record.get("status").and_then(|v| v.as_str());
        let has_error = matches!(status, Some("error") | Some("failure") | Some("timeout"));

        if !has_error {
            return;
        }

        // Extract error information - only if errorType field exists
        let error_type = record.record.get("errorType").and_then(|v| v.as_str());

        // For init errors, requestId might not exist - use instanceId or generate one
        let request_id = if let Some(rid) = self.extract_request_id_from_record(record) {
            if !rid.is_empty() {
                rid
            } else {
                // No requestId in event, try instanceId for init events
                record
                    .record
                    .get("instanceId")
                    .and_then(|v| v.as_str())
                    .map(|s| format!("init-{}", &s[..8.min(s.len())]))
                    .unwrap_or_else(|| {
                        // Last resort: use context or generate ID
                        let context = self.invocation_context.lock_safe();
                        if !context.request_id.is_empty() && context.request_id != "temp" {
                            context.request_id.clone()
                        } else {
                            format!("init-{}", chrono::Utc::now().timestamp())
                        }
                    })
            }
        } else {
            // No requestId in event, try instanceId for init events
            record
                .record
                .get("instanceId")
                .and_then(|v| v.as_str())
                .map(|s| format!("init-{}", &s[..8.min(s.len())]))
                .unwrap_or_else(|| {
                    // Last resort: use context or generate ID
                    let context = self.invocation_context.lock_safe();
                    if !context.request_id.is_empty() && context.request_id != "temp" {
                        context.request_id.clone()
                    } else {
                        format!("init-{}", chrono::Utc::now().timestamp())
                    }
                })
        };

        // Build error message based on event type and available information
        // Format: YYYY-MM-DDTHH:MM:SSZ request-id Message
        let timestamp = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ");

        let error_message = match event_type {
            "platform.initReport" | "platform.initRuntimeDone" => {
                let phase = record
                    .record
                    .get("phase")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                let function_name = &self.config.aws.function_name;

                if let Some(err_type) = error_type {
                    format!(
                        "{} {} Function: {} Initialization {} failed: {}",
                        timestamp, request_id, function_name, phase, err_type
                    )
                } else {
                    format!(
                        "{} {} Function: {} Initialization {} failed",
                        timestamp, request_id, function_name, phase
                    )
                }
            }
            "platform.runtimeDone" => {
                let metrics = record.record.get("metrics");
                let duration_seconds = if let Some(m) = metrics {
                    m.get("durationMs")
                        .and_then(|v| v.as_f64())
                        .map(|ms| ms / 1000.0)
                } else {
                    None
                };

                // For timeout status, format like CloudWatch timeout message
                if status == Some("timeout") {
                    if let Some(duration) = duration_seconds {
                        format!(
                            "{} {} Task timed out after {:.2} seconds",
                            timestamp, request_id, duration
                        )
                    } else {
                        format!("{} {} Task timed out", timestamp, request_id)
                    }
                } else if let Some(err_type) = error_type {
                    if let Some(duration) = duration_seconds {
                        format!(
                            "{} {} Function invocation failed after {:.2} seconds: {}",
                            timestamp, request_id, duration, err_type
                        )
                    } else {
                        format!(
                            "{} {} Function invocation failed: {}",
                            timestamp, request_id, err_type
                        )
                    }
                } else {
                    if let Some(duration) = duration_seconds {
                        format!(
                            "{} {} Function invocation failed after {:.2} seconds",
                            timestamp, request_id, duration
                        )
                    } else {
                        format!("{} {} Function invocation failed", timestamp, request_id)
                    }
                }
            }
            "platform.restoreRuntimeDone" | "platform.restoreReport" => {
                if let Some(err_type) = error_type {
                    format!(
                        "{} {} Runtime restore failed: {}",
                        timestamp, request_id, err_type
                    )
                } else {
                    format!("{} {} Runtime restore failed", timestamp, request_id)
                }
            }
            _ => {
                if let Some(err_type) = error_type {
                    format!(
                        "{} {} Platform error ({}): {}",
                        timestamp, request_id, event_type, err_type
                    )
                } else {
                    format!(
                        "{} {} Platform error ({})",
                        timestamp, request_id, event_type
                    )
                }
            }
        };

        // Get invoked function ARN from context, use global fallback if empty
        let invoked_function_arn = {
            let context = self.invocation_context.lock_safe();
            if !context.invoked_function_arn.is_empty() {
                context.invoked_function_arn.clone()
            } else {
                crate::get_global_fallback_arn()
            }
        };

        let lambda_error_type = Self::lambda_error_type_for_status(status);

        // Store detailed error information for potential use in shutdown error synthesis
        // Platform events have more accurate error types than function logs
        if let Some(err_type) = error_type {
            if let Ok(mut last_error) = crate::error_synthesis::LAST_DETECTED_ERROR.lock() {
                *last_error = Some(crate::error_synthesis::LastDetectedError {
                    request_id: request_id.clone(),
                    error_type: err_type.to_string(),
                });
                debug!("Stored platform error type for correlation: {}", err_type);
            }
        }

        // Send error to telemetry endpoint synchronously to ensure it's sent during the current invoke
        let client = Arc::clone(&self.newrelic_client);
        let config = Arc::clone(&self.config);
        let error_msg = error_message.clone();
        let req_id = request_id.clone();
        let func_arn = invoked_function_arn.clone();
        let err_type = lambda_error_type.to_string();

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                crate::error_synthesis::send_lambda_error(
                    &error_msg, &req_id, &func_arn, &err_type, &client, &config,
                )
                .await;
            });
        }

        debug!(
            "Detected platform error in {}: {} - will send to telemetry endpoint",
            event_type,
            error_type.unwrap_or("no errorType field")
        );
    }

    /// Suppress dead_code warning: This method is actually used in send_and_clear_batch_simple
    /// but the compiler cannot detect it in certain build configurations
    #[allow(dead_code)]
    pub(crate) fn extract_request_id_from_message(&self, message: &str) -> Option<String> {
        if message.starts_with("REPORT RequestId: ") {
            if let Some(start) = message.find("REPORT RequestId: ") {
                let after_prefix = &message[start + "REPORT RequestId: ".len()..];
                if let Some(tab_pos) = after_prefix.find('\t') {
                    return Some(after_prefix[..tab_pos].to_string());
                } else {
                    let request_id = after_prefix.split_whitespace().next()?;
                    return Some(request_id.to_string());
                }
            }
        }
        None
    }

    /// Suppress dead_code warning: This method is actually used in send_and_clear_batch_simple
    /// but the compiler cannot detect it in certain build configurations
    #[allow(dead_code)]
    pub(crate) fn extract_log_level_from_message(&self, message: &str) -> &'static str {
        let message_upper = message.to_uppercase();

        if message_upper.contains("ERROR")
            || message_upper.contains("FAIL")
            || message_upper.contains("EXCEPTION")
        {
            "ERROR"
        } else if message_upper.contains("WARN") || message_upper.contains("WARNING") {
            "WARNING"
        } else if message_upper.contains("DEBUG") {
            "DEBUG"
        } else if message_upper.contains("TRACE") {
            "TRACE"
        } else {
            "INFO"
        }
    }

    pub fn process_invoke_event(&self, request_id: &str, invoked_function_arn: &str) {
        let mut context = self.invocation_context.lock_safe();
        context.request_id = request_id.to_string();
        context.invoked_function_arn = invoked_function_arn.to_string();
    }
}

#[async_trait]
impl Flush for PlatformProcessor {
    async fn flush(&self) -> Result<()> {
        // Platform logs are added directly to log batch, so they flush with regular logs
        // No separate flushing needed
        Ok(())
    }
}
