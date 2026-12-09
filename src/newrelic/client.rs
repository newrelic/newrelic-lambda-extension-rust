// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::{
    config::ExtensionConfig,
    newrelic::{payload, tls_fallback::DualTlsClient},
    version::VersionInfo,
};
use reqwest::{header, Client, NoProxy, Proxy};
use tracing::{debug, info, warn};

pub(crate) const EXTENSION_NAME: &str = env!("CARGO_PKG_NAME");
pub(crate) const EXTENSION_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Per-request total timeout for every send in the `high` tier (agent payload,
/// collector telemetry, logs, Metric API). Not used by the APM preconnect/connect
/// handshake, which keeps its own `apm_handshake_timeout_secs`.
/// shortcut: fixed per-tier value with no body-size scaling; scale it if large payloads time out.
pub(crate) const SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);

/// TCP + TLS connect bound, the only client-level timeout (same as `main`). Each
/// request sets its own total `.timeout()`, so the APM handshake is never capped
/// by a send timeout.
pub(crate) const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The `high` tier: APM mode with `NEW_RELIC_EXTENSION_SEND_TIER=high`, not on LMI
/// (same rule as `set_reports_ride_the_batch` in `main.rs`).
pub(crate) fn is_high_tier(config: &ExtensionConfig) -> bool {
    config.extension.send_tier == crate::send::SendTier::High
        && config.new_relic.apm_lambda_mode
        && !config.deployment.is_lmi()
}

/// Per-request total timeout for `NewRelicClient` sends (logs, agent payload):
/// `SEND_TIMEOUT` in the high tier, else `NEW_RELIC_HTTP_TIMEOUT` (serverless only) or 2400 ms as in `main`.
pub(crate) fn client_send_timeout(config: &ExtensionConfig) -> std::time::Duration {
    if is_high_tier(config) {
        SEND_TIMEOUT
    } else {
        config.new_relic.http_timeout.unwrap_or(crate::config::DEFAULT_HTTP_TIMEOUT)
    }
}

/// Error type for outbound telemetry sends.
/// Distinguishes network failures from server-side exhaustion so callers
/// can decide whether to buffer for cross-invocation retry.
#[derive(Debug)]
pub enum SendError {
    Network(reqwest::Error),
    ServerExhausted { status: u16 },
    ClientRejected { status: u16 },
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Network(e) => write!(f, "network error: {}", e),
            Self::ServerExhausted { status } => {
                write!(f, "server error {} after max retries", status)
            },
            Self::ClientRejected { status } => {
                write!(f, "client error {} (not retryable)", status)
            },
        }
    }
}

pub(crate) fn get_extension_name_with_version() -> String {
    format!("{}:{}", EXTENSION_NAME, EXTENSION_VERSION)
}

pub(crate) fn get_backoff_delay(retry_attempt: usize) -> std::time::Duration {
    match retry_attempt {
        1 => std::time::Duration::from_millis(200),
        2 => std::time::Duration::from_millis(400),
        _ => std::time::Duration::from_millis(900),
    }
}

/// Backoff schedule used only when `NEW_RELIC_DATA_COLLECTION_TIMEOUT` is set:
/// 200ms for attempts 1-3, doubling every 3 attempts, capped at 3s. Matches the
/// New Relic Go extension's schedule.
pub(crate) fn get_growing_backoff_delay(retry_attempt: usize) -> std::time::Duration {
    let stage = retry_attempt.saturating_sub(1) / 3;
    let ms = 200u64.saturating_mul(1u64 << stage.min(4));
    std::time::Duration::from_millis(ms.min(3000))
}

/// Pull a short, human-readable message out of an error response body.
/// HTML error pages (e.g. "503 Service Unavailable" from an upstream proxy) are
/// reduced to their `<title>` text instead of dumping the full page into logs.
pub(crate) fn summarize_response_body(body: &str) -> String {
    let trimmed = body.trim();
    if let (Some(start), Some(end)) = (trimmed.find("<title>"), trimmed.find("</title>")) {
        let start = start + "<title>".len();
        if start < end {
            return trimmed[start..end].trim().to_string();
        }
    }
    trimmed.chars().take(200).collect()
}

/// Whether another retry attempt is allowed.
/// `budget` is `config.new_relic.data_collection_timeout`:
/// - `None` (env var unset): preserves the existing fixed-count behavior — same
///   `max_retries` the caller already uses today.
/// - `Some(b)`: the env var is present, so retries continue until `b` has elapsed
///   since the first attempt, capped at 20 attempts as a safety net (matches the
///   Go extension) — `max_retries` is not used in this branch.
pub(crate) fn retry_allowed(
    retries: usize,
    elapsed: std::time::Duration,
    budget: Option<std::time::Duration>,
    max_retries: usize,
) -> bool {
    match budget {
        Some(b) => retries < 20 && elapsed < b,
        None => retries < max_retries,
    }
}

/// `host[:port]` of a URL string for logging — never the path or query.
pub fn host_of(url: &str) -> String {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|u| u.host_str().map(|h| u.port().map_or_else(|| h.to_string(), |p| format!("{h}:{p}"))))
        .unwrap_or_else(|| "unknown host".to_string())
}

/// `host[:port]` of the request behind a reqwest error, for logging. Call BEFORE
/// `without_url()`; never log the error's own Display until the URL is stripped.
pub fn error_host(e: &reqwest::Error) -> String {
    e.url().map_or_else(|| "unknown host".to_string(), |u| host_of(u.as_str()))
}

/// `Display` of an error and every cause, joined with ": ". Pass an error whose URL was already stripped
/// (`without_url()`): reqwest's own text is then only "error sending request", and the real reason
/// (connection refused, DNS failure, TLS alert) lives in the causes.
pub fn error_chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        let _ = std::fmt::Write::write_fmt(&mut out, format_args!(": {cause}"));
        source = cause.source();
    }
    strip_urls(&out)
}

/// Replace any `scheme://...` token with `[url removed]`. A deeper cause (proxy/connector error) can
/// embed a URL; this keeps one from ever reaching a log.
pub(crate) fn strip_urls(text: &str) -> String {
    static URL: std::sync::LazyLock<regex::Regex> =
        std::sync::LazyLock::new(|| regex::Regex::new(r#"[A-Za-z][A-Za-z0-9+.-]*://[^\s)"']+"#).expect("static regex"));
    URL.replace_all(text, "[url removed]").into_owned()
}

/// `host[:port]` of a proxy URL (scheme, credentials and path dropped) for logging.
/// Anything that does not parse as a URL logs a constant, never a piece of the input: an unencoded
/// `/`, `?` or `#` in a proxy password makes the URL invalid, and cutting it by hand would print `user:pa`.
pub fn bare_host(url: &str) -> String {
    let first_delim = url.find(['/', '?', '#']).unwrap_or(url.len());
    let with_scheme = match url.find("://") {
        Some(i) if i < first_delim => url.to_string(),
        _ => format!("http://{url}"),
    };
    let host = host_of(&with_scheme);
    if host == "unknown host" { "<unparseable URL>".to_string() } else { host }
}

/// Make server-supplied text safe to log: mask every secret (license key, run id, ...)
/// and drop URL query strings (`?license_key=...&run_id=...`).
///
/// A proxy or middlebox error page can echo the request URL and headers back in the body.
pub fn redact_secrets(text: &str, secrets: &[&str]) -> String {
    static QUERY: std::sync::LazyLock<regex::Regex> =
        // infallible: constant pattern
        std::sync::LazyLock::new(|| regex::Regex::new(r#"\?[A-Za-z0-9_.-]+=[^\s"'<>]*"#).expect("static regex"));
    // Also mask the percent-encoded form: a proxy can echo the key as it appeared in a URL.
    let masked = secrets.iter().filter(|s| !s.is_empty()).fold(text.to_string(), |acc, s| {
        let encode = |upper: bool| -> String {
            s.bytes().map(|b| match (b.is_ascii_alphanumeric(), upper) {
                (true, _) => (b as char).to_string(),
                (false, true) => format!("%{b:02X}"),
                (false, false) => format!("%{b:02x}"),
            }).collect()
        };
        acc.replace(*s, "[REDACTED]").replace(&encode(true), "[REDACTED]").replace(&encode(false), "[REDACTED]")
    });
    QUERY.replace_all(&masked, "?[query removed]").into_owned()
}

/// Parse a proxy URL string into a `reqwest::Proxy` for all traffic.
/// Excludes localhost/loopback from proxying (Lambda Extensions API, telemetry listener).
/// Returns `None` and logs a warning if the URL is invalid.
pub fn build_proxy(proxy_url: &str) -> Option<Proxy> {
    match Proxy::all(proxy_url) {
        Ok(proxy) => {
            let no_proxy = NoProxy::from_string("localhost, 127.0.0.1, [::1]");
            Some(proxy.no_proxy(no_proxy))
        }
        Err(e) => {
            warn!("Invalid proxy URL (host {}), proceeding without proxy: {}", bare_host(proxy_url), e.without_url());
            None
        }
    }
}

/// Build a reqwest Client for outbound New Relic traffic.
///
/// - When `proxy_url` is `Some`, configures an explicit proxy and disables
///   reqwest's auto-detection of `HTTP_PROXY`/`HTTPS_PROXY` env vars
///   (calling `.proxy()` sets `auto_sys_proxy = false` internally).
/// - When `proxy_url` is `None`, auto-detection remains active as a fallback,
///   so `HTTPS_PROXY` still works for users who rely on it.
/// - Localhost/loopback is always excluded from proxying via `NoProxy`.
pub fn build_outbound_client(proxy_url: Option<&str>) -> DualTlsClient {
    let proxy_url = proxy_url.map(str::to_string);
    DualTlsClient::build(move || {
        let mut builder = Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .pool_max_idle_per_host(10)
            .tcp_keepalive(std::time::Duration::from_secs(30));

        if let Some(url) = proxy_url.as_deref() {
            if let Some(proxy) = build_proxy(url) {
                builder = builder.proxy(proxy);
            }
        }

        builder
    })
}

#[derive(Debug)]
pub struct NewRelicClient {
    client: DualTlsClient,
    /// Per-request total timeout, from `client_send_timeout`.
    send_timeout: std::time::Duration,
    cached_version_attrs: std::sync::OnceLock<serde_json::Map<String, serde_json::Value>>,
    /// Static log common-attributes: plugin name, faas.name, aws.logGroup, NR_TAGS,
    /// and version tags. faas.arn and aws.logStream are per-call and inserted
    /// separately (aws.logStream can change/appear after this is first cached — see
    /// `telemetry::normal_log_stream`). Cached on first log send.
    cached_static_log_attrs: std::sync::OnceLock<serde_json::Map<String, serde_json::Value>>,
    /// Per-ARN cached common-attributes JSON string (includes faas.arn).
    /// Avoids re-serializing the common block on every send — only the logs array changes.
    cached_common_json_by_arn: dashmap::DashMap<String, String>,
}

impl NewRelicClient {
    /// Creates a new New Relic client with the provided configuration.
    pub fn new(config: &ExtensionConfig) -> Self {
        let license_key = config.new_relic.license_key.as_deref().unwrap_or_default();

        let mut headers = header::HeaderMap::new();
        match header::HeaderValue::from_str(license_key) {
            Ok(v) => { headers.insert("Api-Key", v); }
            // Never panic at startup on a malformed key (stray control/non-ASCII char); never print the key.
            Err(_) => warn!("License key contains characters not allowed in an HTTP header (control characters such as a newline) - Api-Key header omitted, so log sends will be rejected; check the key"),
        }
        headers.insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/json"),
        );
        headers.insert(
            "User-Agent",
            header::HeaderValue::from_str(&get_extension_name_with_version())
                .unwrap_or_else(|_| header::HeaderValue::from_static("newrelic-lambda-extension")),
        );

        let proxy_url = config.new_relic.proxy_url.clone();
        let proxy_logged = std::sync::atomic::AtomicBool::new(false);

        let client = DualTlsClient::build(move || {
            let mut builder = Client::builder()
                .default_headers(headers.clone())
                .connect_timeout(CONNECT_TIMEOUT)
                .pool_idle_timeout(std::time::Duration::from_secs(90))
                .pool_max_idle_per_host(10)
                .tcp_keepalive(std::time::Duration::from_secs(30));

            if let Some(ref proxy_url) = proxy_url {
                if let Some(proxy) = build_proxy(proxy_url) {
                    if !proxy_logged.swap(true, std::sync::atomic::Ordering::Relaxed) {
                        info!("Proxy configured for New Relic client");
                    }
                    builder = builder.proxy(proxy);
                }
            }

            builder
        });

        Self {
            client,
            send_timeout: client_send_timeout(config),
            cached_version_attrs: std::sync::OnceLock::new(),
            cached_static_log_attrs: std::sync::OnceLock::new(),
            cached_common_json_by_arn: dashmap::DashMap::new(),
        }
    }

    /// Creates a no-op New Relic client for disabled mode.
    pub fn new_noop() -> Self {
        let client = DualTlsClient::build(|| {
            Client::builder()
                .no_proxy()
                .timeout(std::time::Duration::from_millis(100))
        });

        Self {
            client,
            send_timeout: std::time::Duration::from_millis(100),
            cached_version_attrs: std::sync::OnceLock::new(),
            cached_static_log_attrs: std::sync::OnceLock::new(),
            cached_common_json_by_arn: dashmap::DashMap::new(),
        }
    }

    /// Sends a batch of logs to New Relic.
    /// Uses pre-serialized common block per-ARN and builds final JSON via string concat
    /// to avoid cloning Map + re-serializing common attributes on every call.
    pub async fn send_logs(
        &self,
        config: &ExtensionConfig,
        batch: &[payload::LogMessage],
        function_arn: &str,
    ) -> Result<(), SendError> {
        self.send_logs_inner(config, batch, function_arn, false).await
    }

    /// Like `send_logs`, but one attempt only: a failure is returned for the caller to carry forward.
    pub async fn send_logs_once(
        &self,
        config: &ExtensionConfig,
        batch: &[payload::LogMessage],
        function_arn: &str,
    ) -> Result<(), SendError> {
        self.send_logs_inner(config, batch, function_arn, true).await
    }

    async fn send_logs_inner(
        &self,
        config: &ExtensionConfig,
        batch: &[payload::LogMessage],
        function_arn: &str,
        single_attempt: bool,
    ) -> Result<(), SendError> {
        if batch.is_empty() {
            warn!("Attempted to send empty log batch");
            return Ok(());
        }

        if config.new_relic.license_key.is_none() {
            warn!("New Relic license key is not set, skipping log send");
            return Ok(());
        }

        // Defensive: `function_arn` is written verbatim into the common `faas.arn`
        // attribute below. Every caller resolves a real/fallback ARN (and re-buffers
        // rather than send when none is available), so this is unreachable today — but
        // guard here so a future refactor can never silently emit `faas.arn:""`.
        if function_arn.is_empty() {
            warn!(
                "send_logs called with empty ARN — skipping {} log(s) to avoid emitting an empty faas.arn",
                batch.len()
            );
            return Ok(());
        }

        let log_count = batch.len();
        debug!("Sending {} log messages to NR", log_count);

        // Get or build the cached common JSON for this ARN
        let common_json = self.get_or_build_common_json(config, function_arn);

        // Serialize just the logs array
        let logs_json = match serde_json::to_string(&batch) {
            Ok(j) => j,
            Err(e) => {
                warn!("Failed to serialize log batch: {}", e);
                return Ok(());
            }
        };

        // Build final payload: [{"common": <cached>, "logs": <batch>}]
        let body = format!(r#"[{{"common":{{"attributes":{}}},"logs":{}}}]"#, common_json, logs_json);

        self.send_payload_raw(
            &config.new_relic.log_endpoint,
            body,
            Some(log_count),
            config.new_relic.data_collection_timeout,
            single_attempt,
            config.new_relic.license_key.as_deref().unwrap_or_default(),
        )
        .await
    }

    /// Build or retrieve the pre-serialized common attributes JSON for a given ARN.
    fn get_or_build_common_json(&self, config: &ExtensionConfig, function_arn: &str) -> String {
        if let Some(cached) = self.cached_common_json_by_arn.get(function_arn) {
            return cached.clone();
        }

        let static_attrs = self.cached_static_log_attrs.get_or_init(|| {
            let mut attrs = serde_json::Map::new();
            attrs.insert("plugin".to_string(), serde_json::json!(get_extension_name_with_version()));
            attrs.insert("faas.name".to_string(), serde_json::json!(&config.aws.function_name));
            // Extensions cannot read AWS_LAMBDA_LOG_GROUP_NAME directly (excluded from
            // the extension process's environment per AWS's Extensions API docs), so
            // this is derived from function_name using AWS's default log-group naming
            // convention — same precedent as `error_synthesis.rs`/`agent/payload.rs`.
            // Wrong only for functions with a customer-configured custom log group.
            // Guarded the same way as faas.arn's empty-ARN check in `send_logs`: never
            // stamp a placeholder before function_name is resolved from registration.
            if !config.aws.function_name.is_empty() && config.aws.function_name != "unknown" {
                attrs.insert(
                    "aws.logGroup".to_string(),
                    serde_json::json!(format!("/aws/lambda/{}", config.aws.function_name)),
                );
            }
            for (key, value) in crate::config::get_nr_tags() {
                debug!("Adding NR_TAGS to log payload: {}={}", key, value);
                attrs.insert(key.clone(), serde_json::json!(value));
            }
            // NEW_RELIC_LABELS (agent-specs/Labels.md) - additive, alongside NR_TAGS
            // above. Per spec, forwarded-log attributes for labels are prefixed
            // `tags.<label_type>`; NR_TAGS attributes stay unprefixed, unchanged.
            for (key, value) in crate::config::get_new_relic_labels() {
                let attr_key = format!("tags.{key}");
                debug!("Adding NEW_RELIC_LABELS to log payload: {attr_key}={value}");
                attrs.insert(attr_key, serde_json::json!(value));
            }
            attrs
        });

        let mut common_attributes = static_attrs.clone();
        common_attributes.insert("faas.arn".to_string(), serde_json::json!(function_arn));

        if config.new_relic.add_version_detail_tags {
            let version_attrs = self.cached_version_attrs.get_or_init(|| {
                let version_info = VersionInfo::get_or_detect(config.new_relic.layer_version.clone());
                let version_tags = version_info.as_tags();
                let mut attrs = serde_json::Map::new();
                for (key, value) in version_tags {
                    attrs.insert(key, serde_json::json!(value));
                }
                attrs
            });
            common_attributes.extend(version_attrs.clone());
        }

        // LMI host metadata. `platform.initStart` fires during init phase
        // immediately after Telemetry API subscription, so by the time the
        // first per-ARN cache build happens (during the first log send), the
        // global static is already populated. None on Standard Lambda.
        if let Some(meta) = crate::telemetry::managed_instance::try_read_metadata() {
            common_attributes.insert(
                "aws.lambda.managedInstance.instanceId".to_string(),
                serde_json::json!(meta.instance_id),
            );
            if let Some(max_memory) = meta.instance_max_memory {
                common_attributes.insert(
                    "aws.lambda.managedInstance.instanceMaxMemory".to_string(),
                    serde_json::json!(max_memory),
                );
            }
        }

        // Best-effort `aws.logStream` on Standard Lambda only — see
        // `telemetry::normal_log_stream` for why this can't just be an env var read.
        // `None` on LMI (that deployment's `instanceId` means something different;
        // see the managed-instance block above) and on Standard Lambda until the
        // first `platform.initStart` of the cold start has been processed.
        if let Some(log_stream) = crate::telemetry::normal_log_stream::try_read() {
            common_attributes.insert("aws.logStream".to_string(), serde_json::json!(log_stream));
        }

        let json = serde_json::to_string(&common_attributes).unwrap_or_else(|_| "{}".to_string());
        self.cached_common_json_by_arn.insert(function_arn.to_string(), json.clone());
        json
    }

    /// Sends the wrapped agent payload to the New Relic collector.
    pub async fn send_agent_payload(
        &self,
        config: &ExtensionConfig,
        payload_json: &str,
    ) -> Result<(), reqwest::Error> {
        if config.new_relic.license_key.is_none() {
            warn!("[agentsend] New Relic license key is not set, skipping agent payload send");
            return Ok(());
        }
        
        let start_time = std::time::Instant::now();
        let uncompressed_size = payload_json.len();
        debug!("Sending agent payload to NR: {} bytes", uncompressed_size);

        let mut retries = 0;
        const MAX_RETRIES: usize = 3;
        let budget = config.new_relic.data_collection_timeout;

        loop {
            
            let res = self.client.active()
                .post(&config.new_relic.telemetry_endpoint)
                .header("X-License-Key", config.new_relic.license_key.as_deref().unwrap_or_default())
                .header(header::CONTENT_TYPE, "application/json")
                .timeout(self.send_timeout)
                .body(payload_json.to_string())
                .send()
                .await;

            match res {
                Ok(response) => {
                    crate::newrelic::conn_reuse::note_connection("agent-payload", &response);
                    let status = response.status();
                    
                    if status.is_success() {
                        let duration = start_time.elapsed();
                        debug!("Agent payload sent: {} bytes, duration: {:?}", uncompressed_size, duration);
                        return Ok(());
                    } else {
                        let response_text = redact_secrets(
                            &response.text().await.unwrap_or_else(|_| "Failed to read response".to_string()),
                            &[config.new_relic.license_key.as_deref().unwrap_or_default()],
                        );
                        if retries == 0 {
                            warn!("[agentsend] Failed to send agent payload. Status: {}, Response: {}", status, summarize_response_body(&response_text));
                        }

                        if status.is_client_error() {
                            warn!("[agentsend] Client error (4xx), not retrying");
                            return Ok(());
                        }

                        if retry_allowed(retries, start_time.elapsed(), budget, MAX_RETRIES) {
                            retries += 1;
                            let delay = match budget {
                                Some(_) => get_growing_backoff_delay(retries),
                                None => get_backoff_delay(retries),
                            };
                            debug!("[agentsend] retry attempt {}, data_collection_timeout: {:?}, next delay: {:?}", retries, budget, delay);
                            tokio::time::sleep(delay).await;
                        } else {
                            warn!("[agentsend] Exhausted {} retries over {:?} - unable to send data to endpoint", retries, start_time.elapsed());
                            return Ok(());
                        }
                    }
                }
                Err(e) => {
                    crate::newrelic::tls_fallback::classify_and_maybe_flip(&e);
                    let host = error_host(&e);
                    let e = e.without_url();

                    if retries == 0 {
                        let chain = error_chain(&e);
                        if chain.contains("BrokenPipe") || chain.contains("Broken pipe") || chain.contains("ConnectionReset") || chain.contains("Connection reset") {
                            warn!("[agentsend] Connection issue with {} (will retry): {}", host, chain);
                        } else if e.is_timeout() {
                            warn!("[agentsend] Request timeout after {:?} to {} (will retry): {}", self.send_timeout, host, chain);
                        } else {
                            warn!("[agentsend] Network error to {}: {}", host, chain);
                        }
                    }

                    if retry_allowed(retries, start_time.elapsed(), budget, MAX_RETRIES) {
                        retries += 1;
                        let delay = match budget {
                            Some(_) => get_growing_backoff_delay(retries),
                            None => get_backoff_delay(retries),
                        };
                        debug!("[agentsend] retry attempt {}, data_collection_timeout: {:?}, next delay: {:?}", retries, budget, delay);
                        tokio::time::sleep(delay).await;
                    } else {
                        warn!("[agentsend] Exhausted {} retries over {:?} - unable to send data to {}: {}", retries, start_time.elapsed(), host, e);
                        return Err(e);
                    }
                }
            }
        }
    }

    /// Sends a pre-built JSON body string to an endpoint (compress + retry).
    /// Used by send_logs to avoid double-serialization when common block is pre-cached.
    async fn send_payload_raw(
        &self,
        endpoint: &str,
        body: String,
        log_count: Option<usize>,
        budget: Option<std::time::Duration>,
        single_attempt: bool,
        license_key: &str,
    ) -> Result<(), SendError> {
        let start_time = std::time::Instant::now();
        let uncompressed_size = body.len();

        const GZIP_MIN_BYTES: usize = 512;

        let (send_bytes, use_gzip): (bytes::Bytes, bool) = if uncompressed_size < GZIP_MIN_BYTES {
            (bytes::Bytes::from(body.into_bytes()), false)
        } else {
            let raw = bytes::Bytes::from(body.into_bytes());
            let raw_for_spawn = raw.clone();
            let compressed = tokio::task::spawn_blocking(move || -> Option<Vec<u8>> {
                use flate2::write::GzEncoder;
                use flate2::Compression;
                use std::io::Write;
                let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
                enc.write_all(&raw_for_spawn).and_then(|_| enc.finish()).ok()
            })
            .await
            .ok()
            .flatten();

            match compressed {
                Some(c) => (bytes::Bytes::from(c), true),
                None => {
                    debug!("gzip compression failed; sending uncompressed");
                    (raw, false)
                }
            }
        };

        debug!("Sending payload to NR endpoint: {} bytes{}",
            send_bytes.len(),
            if use_gzip { format!(" (gzip, uncompressed: {})", uncompressed_size) } else { String::new() });

        let mut retries = 0;
        const MAX_RETRIES: usize = 3;

        loop {
            let mut request = self.client.active()
                .post(endpoint)
                .header("Content-Type", "application/json");
            if use_gzip {
                request = request.header("Content-Encoding", "gzip");
            }
            let res = request
                .timeout(self.send_timeout)
                .body(send_bytes.clone())
                .send()
                .await;

            match res {
                Ok(response) => {
                    crate::newrelic::conn_reuse::note_connection("logs", &response);
                    let status = response.status();
                    if status.is_success() {
                        let duration = start_time.elapsed();
                        if let Some(count) = log_count {
                            debug!("Logs sent: {} logs, {} bytes, duration: {:?}", count, uncompressed_size, duration);
                        }
                        return Ok(());
                    } else {
                        let response_text = summarize_response_body(&redact_secrets(&response.text().await.unwrap_or_default(), &[license_key]));
                        if retries == 0 {
                            warn!("Failed to send data. Status: {}, Response: {}", status, response_text);
                        }
                        if status.is_client_error() {
                            return Err(SendError::ClientRejected { status: status.as_u16() });
                        }
                        if !single_attempt && retry_allowed(retries, start_time.elapsed(), budget, MAX_RETRIES) {
                            retries += 1;
                            let delay = match budget {
                                Some(_) => get_growing_backoff_delay(retries),
                                None => get_backoff_delay(retries),
                            };
                            debug!("retry attempt {}, data_collection_timeout: {:?}, next delay: {:?}", retries, budget, delay);
                            tokio::time::sleep(delay).await;
                            continue;
                        } else {
                            return Err(SendError::ServerExhausted { status: status.as_u16() });
                        }
                    }
                }
                Err(e) => {
                    crate::newrelic::tls_fallback::classify_and_maybe_flip(&e);
                    let host = error_host(&e);
                    let e = e.without_url();

                    if retries == 0 {
                        warn!("Network error sending payload to {}: {}", host, crate::newrelic::send_error::describe_reqwest_error(&e));
                    }
                    if !single_attempt && retry_allowed(retries, start_time.elapsed(), budget, MAX_RETRIES) {
                        retries += 1;
                        let delay = match budget {
                            Some(_) => get_growing_backoff_delay(retries),
                            None => get_backoff_delay(retries),
                        };
                        debug!("retry attempt {}, data_collection_timeout: {:?}, next delay: {:?}", retries, budget, delay);
                        tokio::time::sleep(delay).await;
                        continue;
                    } else {
                        return Err(SendError::Network(e));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
