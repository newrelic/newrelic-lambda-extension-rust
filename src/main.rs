// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#![deny(clippy::all)]
#![deny(clippy::pedantic)]
#![deny(clippy::unwrap_used)]
#![deny(missing_debug_implementations)]

mod config;
mod telemetry;
mod logs;
mod platform;
mod newrelic;
mod context;
mod agent;
mod credentials;
mod trace;
mod version;
mod apm;
mod runtime;
mod request;
mod event_loop;
mod event_loop_lmi;
mod send;
mod error_synthesis;
#[cfg(test)]
mod log_hygiene_tests;
#[cfg(test)]
mod no_panic_tests;
mod sync_util;
#[cfg(test)]
mod log_hygiene_local_tests;
#[cfg(test)]
mod error_synthesis_tests;
#[cfg(test)]
mod startup_tests;

#[cfg(debug_assertions)]
mod test_telemetry;

use std::{
    env,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use tokio::sync::mpsc;
use once_cell::sync::Lazy;

use tracing::{debug, error, info, warn};
use reqwest::Client;

use crate::{
    context::InvocationContext,
    telemetry::listener::start_listener_for_config,
    newrelic::client::NewRelicClient,
    credentials::get_new_relic_license_key,
    request::ProcessorFactory,
    event_loop::{
        run_infinite_event_loop, ExtensionComponents,
        cleanup_old_failed_payloads,
    },
};

const EXTENSION_NAME: &str = env!("CARGO_PKG_NAME");
const EXTENSION_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Global current invocation context for telemetry processors
/// Following Go extension pattern: ARN starts empty, gets set by first INVOKE event
/// Uses RwLock for optimal concurrent read performance (multiple processors can read simultaneously)
static CURRENT_INVOCATION_CONTEXT: Lazy<Arc<RwLock<InvocationContext>>> = Lazy::new(|| {
    Arc::new(RwLock::new(InvocationContext {
        request_id: String::new(),
        invoked_function_arn: String::new(),
        trace_id: None,
    }))
});

/// Get the global fallback ARN from the registration context.
/// This is always set during extension registration (from account_id + region + function_name)
/// and updated on every INVOKE event. Returns empty string only if the RwLock is poisoned
/// (which requires a panic during write — essentially impossible in production).
pub fn get_global_fallback_arn() -> String {
    if let Ok(global_ctx) = CURRENT_INVOCATION_CONTEXT.read() {
        if !global_ctx.invoked_function_arn.is_empty() {
            return global_ctx.invoked_function_arn.clone();
        }
    }
    // This should never happen after registration — log it as critical
    tracing::error!("CRITICAL: Global fallback ARN unavailable — CURRENT_INVOCATION_CONTEXT is empty or poisoned");
    String::new()
}

/// Global flag to track if this is a warm start (for performance optimization)
static IS_WARM_START: Lazy<Arc<std::sync::atomic::AtomicBool>> =
    Lazy::new(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));

/// Set to true when platform.initReport is received under LMI — the only reliable
/// cold-start signal available when INVOKE events are not delivered.
/// Used to trigger version-detail tagging exactly once per execution environment.
static LMI_COLD_START_SEEN: Lazy<Arc<std::sync::atomic::AtomicBool>> =
    Lazy::new(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));

/// Set once a SHUTDOWN event is being handled. While set, the extension stops
/// forwarding its OWN (`extension`-type) logs to New Relic: the authoritative
/// "telemetry dropped" record is sent directly as a single structured diagnostic, so
/// the re-ingested stdout copies of the extension's shutdown lines would only be
/// duplicates. CloudWatch still receives everything (stdout is unaffected); function
/// and platform logs are still forwarded. One-way latch — never reset.
pub(crate) static IS_SHUTTING_DOWN: Lazy<Arc<std::sync::atomic::AtomicBool>> =
    Lazy::new(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));

/// Global APM app instance (for sending platform.report metrics in APM mode)
static APM_APP: Lazy<Arc<tokio::sync::RwLock<Option<apm::ApmApp>>>> =
    Lazy::new(|| Arc::new(tokio::sync::RwLock::new(None)));

// Request routing uses CURRENT_ACTIVE_REQUEST_ID (2.4.1 approach)
// Agent payloads are routed to the active request's buffer via request::route_payload_to_request_buffer

/// Main entry point with CRITICAL panic safety to prevent Lambda crashes
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    std::panic::set_hook(Box::new(|panic_info| {
        let location = if let Some(location) = panic_info.location() {
            format!("{}:{}", location.file(), location.line())
        } else {
            "unknown location".to_string()
        };

        let message = if let Some(s) = panic_info.payload().downcast_ref::<&str>() {
            *s
        } else if let Some(s) = panic_info.payload().downcast_ref::<String>() {
            s.as_str()
        } else {
            "unknown panic message"
        };

        eprintln!(
            "[NR_EXT] ERROR Extension panic caught (Lambda will continue): {}",
            message
        );
        eprintln!("[NR_EXT] ERROR Panic location: {}", location);
    }));

    let extension_handle = tokio::spawn(async move {
        run_extension().await
    });

    match extension_handle.await {
        Ok(extension_result) => match extension_result {
            Ok(_) => {
                eprintln!("[NR_EXT] INFO Extension completed successfully");
                return Ok(());
            }
            Err(e) => {
                eprintln!(
                    "[NR_EXT] ERROR Extension failed but continuing gracefully: {}",
                    e
                );
                eprintln!("[NR_EXT] WARN Lambda function will continue without New Relic monitoring");
                stay_alive_until_shutdown().await;
                return Ok(());
            }
        },
        // Task panicked - Lambda will continue but extension is inactive
        Err(join_error) => {
            eprintln!("[NR_EXT] CRITICAL Extension panicked but Lambda will continue");
            if join_error.is_panic() {
                eprintln!("[NR_EXT] CRITICAL Panic detected: {:?}", join_error);
            }
            eprintln!("[NR_EXT] INFO Lambda function will continue without New Relic monitoring");
            stay_alive_until_shutdown().await;
            return Ok(());
        }
    }
}

/// Run the extension in true no-op mode - follows Extension API lifecycle but does nothing
/// Registers with Extension API and waits for INVOKE/SHUTDOWN events but processes nothing
async fn run_noop_extension() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    debug!("Extension running in NO-OP mode - no telemetry will be collected");
    eprintln!(
        "[NR_EXT] INFO Extension running in NO-OP mode - Lambda function will continue normally"
    );

    let (client, extension_id) = registered_client().await?;

    debug!("Extension registered in no-op mode");

    loop {
        match runtime::fetch_next_event(&client, &extension_id).await {
            Ok(runtime::LambdaRuntimeEvent::Invoke {
                request_id,
                invoked_function_arn: _,
                deadline_ms: _,
            }) => {
                debug!(
                    "No-op mode: Received INVOKE event for request {}, doing nothing",
                    request_id
                );
            }
            Ok(runtime::LambdaRuntimeEvent::Shutdown { shutdown_reason }) => {
                debug!(
                    "No-op mode: Extension shutting down: {}",
                    shutdown_reason
                );
                break;
            }
            Err(e) => {
                error!(
                    "Error receiving next event in no-op mode: {:?}. Continuing.",
                    e
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }

    Ok(())
}

/// Main extension logic following correct Lambda extension lifecycle
async fn run_extension() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let extension_startup_time = std::time::Instant::now();

    info!(
        "=== COLD START: Initializing version {} of the New Relic Lambda Extension ===",
        EXTENSION_VERSION
    );

    let extension_components = match perform_one_time_initialization().await {
        Ok(components) => {
            info!("Extension initialization successful");
            components
        }
        Err(e) => {
            error!(
                "Extension initialization failed, entering true no-op mode: {}",
                e
            );
            eprintln!(
                "[NR_EXT] ERROR Initialization failed, entering true no-op mode (Lambda function will continue normally): {}",
                e
            );

            run_noop_extension().await?;
            return Ok(());
        }
    };

    info!(
        "Cold start initialization complete (duration: {:?})",
        extension_startup_time.elapsed()
    );

    let total_events_processed = run_infinite_event_loop(extension_components).await;

    perform_extension_shutdown_cleanup(total_events_processed).await;

    Ok(())
}

/// Override config settings based on runtime environment.
/// For Java runtimes: APM mode requires the Java agent layer to be present.
/// If `/opt/newrelic/java-agent-version.txt` exists and is non-empty, the Java agent
/// layer is installed and APM mode is allowed. Otherwise, APM mode is disabled.
fn apply_runtime_overrides(config: Arc<config::ExtensionConfig>) -> Arc<config::ExtensionConfig> {
    let runtime = version::get_runtime_name();

    if runtime == "java" && config.new_relic.apm_lambda_mode {
        const JAVA_AGENT_VERSION_FILE: &str = "/opt/newrelic/java-agent-version.txt";
        match std::fs::read_to_string(JAVA_AGENT_VERSION_FILE) {
            Ok(version) if !version.trim().is_empty() => {
                info!(
                    "Java agent layer detected (version: {}) — APM mode allowed for Java runtime",
                    version.trim()
                );
                config
            }
            Ok(_) => {
                warn!(
                    "Java runtime detected but {} is empty — disabling APM mode, reverting to serverless mode. To use APM mode, choose a java-agent layer from https://layers.newrelic-external.com/",
                    JAVA_AGENT_VERSION_FILE
                );
                let mut updated = (*config).clone();
                updated.new_relic.apm_lambda_mode = false;
                Arc::new(updated)
            }
            Err(_) => {
                warn!(
                    "Java runtime detected but {} not found — disabling APM mode, reverting to serverless mode. To use APM mode, choose a java-agent layer from https://layers.newrelic-external.com/",
                    JAVA_AGENT_VERSION_FILE
                );
                let mut updated = (*config).clone();
                updated.new_relic.apm_lambda_mode = false;
                Arc::new(updated)
            }
        }
    } else {
        config
    }
}

/// Perform all one-time initialization - called only once per container
async fn perform_one_time_initialization(
) -> Result<ExtensionComponents, Box<dyn std::error::Error + Send + Sync>> {
    let config = config::init_config().clone();
    let config = Arc::new(config);
    let config = apply_runtime_overrides(config);

    if !config.new_relic.extension_enabled {
        debug!("Extension telemetry processing disabled - entering no-op mode");
        let (client, extension_id, _registration) =
            initialize_lambda_runtime_client_and_register().await?;

        let noop_newrelic_client = Arc::new(NewRelicClient::new_noop());
        let noop_apm_app = Arc::new(tokio::sync::RwLock::new(None));
        let noop_processor_factory = Arc::new(ProcessorFactory::new(
            noop_newrelic_client.clone(),
            config.clone(),
            noop_apm_app.clone(),
        ));

        let dummy_context = Arc::new(Mutex::new(InvocationContext {
            request_id: "noop".to_string(),
            invoked_function_arn: "noop".to_string(),
            trace_id: None,
        }));
        let noop_log_processor = noop_processor_factory.create_log_processor(dummy_context.clone());
        let _noop_platform_processor =
            noop_processor_factory.create_platform_processor(dummy_context, noop_log_processor.clone());

        return Ok(ExtensionComponents {
            client,
            extension_id,
            processor_factory: noop_processor_factory,
            newrelic_client: noop_newrelic_client,
            config: config.clone(),
            global_log_processor: noop_log_processor,
            apm_app: Arc::new(tokio::sync::RwLock::new(None)),
            apm_mode_enabled: false,
            apm_client: crate::newrelic::tls_fallback::DualTlsClient::build(Client::builder),
            reconnect_in_flight: Arc::new(tokio::sync::watch::channel(false).0),
            deployment: config.deployment,
        });
    }

    let (license_key_result, registration_result) = tokio::join!(
        resolve_license_key_with_aws_fallback(&config),
        initialize_lambda_runtime_client_and_register()
    );

    let license_key_option = license_key_result?;
    let (client, extension_id, registration) = registration_result?;

    let Some(license_key) = license_key_option else {
        return handle_no_license_key(config, client, extension_id, registration).await;
    };

    let mut updated_config = (*config).clone();
    updated_config.new_relic.license_key = Some(license_key.clone());

    // Resolve datacenter endpoints (US/EU/JP) from license key prefix; env var overrides win
    config::apply_datacenter_endpoints(&license_key, &mut updated_config.new_relic);

    let config = Arc::new(updated_config);

    info!("License key validated and extension registered - proceeding with full initialization");
    
    // Construct registration fallback ARN once from registration response
    // This ARN is used for all telemetry before the first INVOKE event provides the actual invoked_function_arn
    // Also used as fallback when invoked_function_arn is not available
    let registration_fallback_arn = if let Some(ref account_id) = registration.account_id {
        let arn = format!(
            "arn:aws:lambda:{}:{}:function:{}",
            std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".to_string()),
            account_id,
            registration.function_name
        );
        info!("Registration fallback ARN constructed: {}", arn);
        
        // Initialize global invocation context with fallback ARN
        if let Ok(mut global_context) = CURRENT_INVOCATION_CONTEXT.write() {
            global_context.invoked_function_arn = arn.clone();
            debug!("Initialized global context with registration fallback ARN");
        }
        
        Some(arn)
    } else {
        // On LMI, INVOKE never fires so the ARN would never be populated from an INVOKE event.
        // AWS_LAMBDA_FUNCTION_ARN is always set by the Lambda runtime — use it as the fallback ARN.
        let env_arn = std::env::var("AWS_LAMBDA_FUNCTION_ARN").unwrap_or_default();
        if !env_arn.is_empty() {
            info!("Account ID not in registration response; using AWS_LAMBDA_FUNCTION_ARN as fallback ARN: {}", env_arn);
            if let Ok(mut global_context) = CURRENT_INVOCATION_CONTEXT.write() {
                global_context.invoked_function_arn = env_arn.clone();
            }
            Some(env_arn)
        } else {
            warn!("Account ID not provided by Lambda runtime and AWS_LAMBDA_FUNCTION_ARN not set (local testing?) - ARN will be populated from first INVOKE event");
            None
        }
    };

    debug!(
        "NEW_RELIC_COLLECT_TRACE_ID setting: {}",
        config.new_relic.collect_trace_id
    );
    if config.new_relic.add_version_detail_tags {
        debug!("Version detail tagging enabled - will tag function on first invocation");
        debug!("  Extension version: {}", EXTENSION_VERSION);
        debug!("Version detection and tagging will happen lazily on first invocation to avoid AWS SDK initialization during INIT");
    }

    // Check if NEW_RELIC_EXTENSION_SEND_LOGS was used
    let send_logs_env = std::env::var("NEW_RELIC_EXTENSION_SEND_LOGS").ok();
    if let Some(ref send_logs_value) = send_logs_env {
        info!(
            "Log forwarding configured via NEW_RELIC_EXTENSION_SEND_LOGS='{}': function={}, extension={}, platform={}",
            send_logs_value,
            config.extension.send_function_logs,
            config.extension.send_extension_logs,
            config.extension.send_platform_logs
        );
    } else {
        info!(
            "Log forwarding settings: function={}, extension={}, platform={}",
            config.extension.send_function_logs,
            config.extension.send_extension_logs,
            config.extension.send_platform_logs
        );
    }

   

    let mut updated_config = (*config).clone();
    updated_config.aws.update_from_registration(
        registration.function_name,
        registration.function_version,
        registration.account_id,
    );
    let config = Arc::new(updated_config);

    let (agent_telemetry_rx_result, newrelic_client) = tokio::join!(
        initialize_agent_telemetry_ipc_channel(),
        async { Arc::new(NewRelicClient::new(&config)) },
    );

    debug!("Extension components initialized (license key pre-validated)");

    start_agent_collector_if_pipe_ready(agent_telemetry_rx_result, config.deployment);

    cleanup_old_failed_payloads();


    // Build APM client once — stored in ExtensionComponents for reconnects on every invoke
    let apm_client = newrelic::client::build_outbound_client(
        config.new_relic.proxy_url.as_deref(),
    );
    if config.new_relic.proxy_url.is_some() {
        info!("Proxy configured for APM client");
    }

    // Declared before the APM if-else so the INIT spawn and ExtensionComponents share the same channel.
    let reconnect_in_flight = Arc::new(tokio::sync::watch::channel(false).0);

    // Mirror the disabled-telemetry set into the apm module so code paths without
    // ExtensionConfig in scope (telemetry listener) can honor the customer's exclusions.
    apm::collector::set_disabled_telemetry(config.new_relic.apm_disabled_telemetry.clone());
    apm::collector::set_high_tier_sends(newrelic::client::is_high_tier(&config));

    let (apm_app, processor_factory, temp_log_processor, telemetry_listener_address) =
        if config.new_relic.apm_lambda_mode {
            // Reuse the global APM_APP Arc so the telemetry listener (which reads crate::APM_APP)
            // and the event loop both observe the same RwLock. Previously these were two separate
            // Arc instances — the listener's fast-path always saw None.
            let apm_app = Arc::clone(&*APM_APP);

            let license_key = config
                .new_relic
                .license_key
                .clone()
                .ok_or_else(|| "License key must be available for APM mode".to_string())?;

            let handshake_timeout = config.new_relic.apm_handshake_timeout_secs;

            let apm_host = config.new_relic.apm_host.clone();
            let metric_endpoint = config.new_relic.metric_endpoint.clone();
            let function_name = std::env::var("NEW_RELIC_APP_NAME")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| config.aws.function_name.clone());
            let lambda_function_name = config.aws.function_name.clone();
            let function_version = config.aws.function_version.clone().unwrap_or_else(|| "$LATEST".to_string());
            let account_id = config.aws.account_id.clone();
            let region = config.aws.region.clone();

            // Background path: handshake starts immediately during INIT, runs in parallel with
            // the first function invocation. If NEW_RELIC_APM_BLOCKING_HANDSHAKE=true, the
            // event loop will delay calling /next after runtimeDone until run_id + entity_guid
            // are obtained — sandbox stays warm throughout, no freeze risk.
            if config.new_relic.apm_blocking_handshake {
                debug!(
                    "APM Lambda mode enabled - BLOCKING_HANDSHAKE active: will wait after runtimeDone for handshake to complete (timeout: {}s)",
                    handshake_timeout
                );
            } else {
                debug!("APM Lambda mode enabled - background connection strategy (timeout: {}s)", handshake_timeout);
            }

            // Set the flag BEFORE spawning so the first-invoke reconnect guard in the event loop
            // sees it and does not launch a duplicate concurrent handshake.
            // send_replace() always writes the value regardless of receiver count.
            // send() silently fails (returns Err) when no receivers exist, so borrow() would
            // still return false and the guard would fire a duplicate spawn.
            reconnect_in_flight.send_replace(true);
            let flag_clone = reconnect_in_flight.clone();
            let apm_app_clone = Arc::clone(&apm_app);
            let apm_client_clone = apm_client.clone();
            // DeploymentContext is Copy — capture it before the move closure so we don't
            // move/borrow `config` (still used after the spawn).
            let deployment = config.deployment;
            tokio::spawn(async move {
                debug!("Background APM connection started...");
                match apm::ApmApp::new(
                    license_key,
                    apm_host,
                    metric_endpoint,
                    apm_client_clone,
                    function_name,
                    lambda_function_name,
                    function_version,
                    account_id,
                    region,
                    handshake_timeout,
                    deployment,
                )
                .await
                {
                    Ok(app) => {
                        info!(
                            "APM app initialized successfully - Entity GUID: {}",
                            app.get_entity_guid()
                        );
                        let mut global_apm = apm_app_clone.write().await;
                        *global_apm = Some(app);
                        info!("APM connection complete - ready for agent payloads");
                    }
                    Err(e) => {
                        // A permanent auth failure already logged an error and latched APM
                        // off inside ApmApp::new — don't promise a retry that won't happen.
                        if !crate::apm::connection::is_handshake_fatal() {
                            warn!("APM handshake failed at startup: {} - will retry on each invoke until connected", e);
                        }
                    }
                }
                // Clear the flag whether the handshake succeeded or failed — the event loop
                // reconnect guard will retry on the next invoke if needed.
                flag_clone.send_replace(false);
            });

            let processor_factory = Arc::new(ProcessorFactory::new(
                Arc::clone(&newrelic_client),
                Arc::clone(&config),
                Arc::clone(&apm_app),
            ));

            // Create a Mutex-wrapped context for processors (they expect Arc<Mutex<...>>)
            let temp_context = Arc::new(Mutex::new(InvocationContext::default()));
            let temp_log_processor = processor_factory.create_log_processor(temp_context.clone());
            let temp_platform_processor = processor_factory.create_platform_processor(temp_context, temp_log_processor.clone());

            // Set fallback ARN from registration for emergency shutdown before first INVOKE (if available)
            if let Some(ref arn) = registration_fallback_arn {
                temp_log_processor.set_fallback_arn(arn);
            }

            crate::event_loop::set_reports_ride_the_batch(
                config.extension.send_tier == crate::send::SendTier::High
                    && config.new_relic.apm_lambda_mode
                    && !config.deployment.is_lmi(),
            );
            let telemetry_listener_address =
                start_listener_for_config(&config, temp_log_processor.clone(), temp_platform_processor).await;

            (apm_app, processor_factory, temp_log_processor, telemetry_listener_address)
        } else {
            debug!("APM Lambda mode disabled - using sequential initialization");

            // Sequential path: simple flow with no async overhead
            let apm_app = Arc::new(tokio::sync::RwLock::new(None));

            let processor_factory = Arc::new(ProcessorFactory::new(
                Arc::clone(&newrelic_client),
                Arc::clone(&config),
                Arc::clone(&apm_app),
            ));

            // Create a Mutex-wrapped context for processors (they expect Arc<Mutex<...>>)
            let temp_context = Arc::new(Mutex::new(InvocationContext::default()));
            let temp_log_processor = processor_factory.create_log_processor(temp_context.clone());
            let temp_platform_processor = processor_factory.create_platform_processor(temp_context, temp_log_processor.clone());

            // Set fallback ARN from registration for emergency shutdown before first INVOKE (if available)
            if let Some(ref arn) = registration_fallback_arn {
                temp_log_processor.set_fallback_arn(arn);
            }

            crate::event_loop::set_reports_ride_the_batch(
                config.extension.send_tier == crate::send::SendTier::High
                    && config.new_relic.apm_lambda_mode
                    && !config.deployment.is_lmi(),
            );
            let telemetry_listener_address =
                start_listener_for_config(&config, temp_log_processor.clone(), temp_platform_processor).await;

            (apm_app, processor_factory, temp_log_processor, telemetry_listener_address)
        };

    // Standing (client, config, log processor) handle for code that runs independently
    // of the event loop — the standard-mode telemetry listener's platform.report
    // handler, and route_payload_to_request_buffer's immediate agent-payload send
    // under NEW_RELIC_EXTENSION_SYNCHRONOUS_FLUSH — see event_loop::SERVERLESS_SEND_CONTEXT.
    // All three are stable from here on (only ARN-related fields on config are ever
    // overridden after this point).
    let _ = crate::event_loop::SERVERLESS_SEND_CONTEXT.set((
        newrelic_client.clone(),
        config.clone(),
        temp_log_processor.clone(),
    ));

    runtime::subscribe_or_degrade(&client, &extension_id, telemetry_listener_address).await;

    // Log flushing is event-driven: size-based auto-flush inside LogProcessor, plus
    // end-of-execution flush in the event loop gated on platform.runtimeDone, plus
    // shutdown flushes. No periodic wall-clock harvester (the sandbox freezes
    // between invocations so tokio interval timers cannot fire).

    Ok(ExtensionComponents {
        client,
        extension_id,
        processor_factory,
        newrelic_client,
        config: config.clone(),
        global_log_processor: temp_log_processor,
        apm_app,
        apm_mode_enabled: config.new_relic.apm_lambda_mode,
        apm_client,
        reconnect_in_flight,
        deployment: config.deployment,
    })
}

/// Handle case when no license key is available
async fn handle_no_license_key(
    config: Arc<config::ExtensionConfig>,
    client: Arc<Client>,
    extension_id: String,
    registration: runtime::ExtensionRegistrationResponse,
) -> Result<ExtensionComponents, Box<dyn std::error::Error + Send + Sync>> {
    warn!("No license key available after checking all sources. Running in no-op mode.");

    let mut updated_config = (*config).clone();
    updated_config.aws.update_from_registration(
        registration.function_name,
        registration.function_version,
        registration.account_id,
    );
    let config = Arc::new(updated_config);

    let noop_newrelic_client = Arc::new(NewRelicClient::new_noop());
    let noop_apm_app = Arc::new(tokio::sync::RwLock::new(None));
    let noop_processor_factory = Arc::new(ProcessorFactory::new(
        noop_newrelic_client.clone(),
        config.clone(),
        noop_apm_app.clone(),
    ));

    let dummy_context = Arc::new(Mutex::new(InvocationContext {
        request_id: "noop".to_string(),
        invoked_function_arn: "noop".to_string(),
        trace_id: None,
    }));
    let noop_log_processor = noop_processor_factory.create_log_processor(dummy_context.clone());
    let _noop_platform_processor = noop_processor_factory.create_platform_processor(dummy_context, noop_log_processor.clone());

    Ok(ExtensionComponents {
        client,
        extension_id,
        processor_factory: noop_processor_factory,
        newrelic_client: noop_newrelic_client,
        config: config.clone(),
        global_log_processor: noop_log_processor,
        apm_app: Arc::new(tokio::sync::RwLock::new(None)),
        apm_mode_enabled: false,
        apm_client: crate::newrelic::tls_fallback::DualTlsClient::build(Client::builder),
        reconnect_in_flight: Arc::new(tokio::sync::watch::channel(false).0),
        deployment: config.deployment,
    })
}


async fn resolve_license_key_with_aws_fallback(
    config: &Arc<config::ExtensionConfig>,
) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
    let credentials_config = config::Configuration::from(config.as_ref());

    // Early return if license key is already in environment variable
    if !credentials_config.license_key.is_empty() {
        debug!("License key found in environment variable - skipping AWS SDK initialization for credentials");
        return Ok(Some(credentials_config.license_key.clone()));
    }

    // Always attempt to fetch from AWS sources (Secrets Manager, SSM, or fallback to default names)
    debug!("License key not in env var, attempting to fetch from AWS Secrets Manager or SSM Parameter Store");
    match get_new_relic_license_key(&credentials_config).await {
        Ok(key) => {
            info!("Successfully obtained New Relic license key from AWS");
            Ok(Some(key))
        }
        Err(e) => {
            debug!(
                "No license key found from AWS sources: {}. Extension will run in no-op mode.",
                e
            );
            Ok(None)
        }
    }
}

/// Initialize Lambda runtime client and register extension
/// This ensures /next polling is never affected by other HTTP operations
/// The one registration this process made. Lambda allows a single registration per extension process,
/// so every fallback path (no-op mode, panic recovery) must reuse it instead of registering again.
static REGISTRATION: std::sync::OnceLock<(Arc<Client>, String)> = std::sync::OnceLock::new();

async fn registered_client() -> Result<(Arc<Client>, String), Box<dyn std::error::Error + Send + Sync>> {
    if let Some((client, id)) = REGISTRATION.get() {
        return Ok((Arc::clone(client), id.clone()));
    }
    let (client, id, _registration) = initialize_lambda_runtime_client_and_register().await?;
    Ok((client, id))
}

/// Last line of defence: the extension task panicked or failed. Exiting the process would make Lambda
/// fail the customer's invocation with `Extension.Crash`, so keep answering `/next` (no telemetry)
/// until Lambda sends SHUTDOWN.
async fn stay_alive_until_shutdown() {
    if let Err(e) = run_noop_extension().await {
        eprintln!("[NR_EXT] ERROR could not keep the extension alive: {e}");
    }
}

async fn initialize_lambda_runtime_client_and_register(
) -> Result<
    (
        Arc<Client>,
        String,
        runtime::ExtensionRegistrationResponse,
    ),
    Box<dyn std::error::Error + Send + Sync>,
> {
    // Only connect_timeout for TCP setup, NO timeout() for HTTP requests
    // This allows /next to block indefinitely waiting for INVOKE/SHUTDOWN events
    // .no_proxy() disables system proxy env var auto-detection (HTTP_PROXY, HTTPS_PROXY)
    // This client only talks to localhost Lambda Extensions API — must never go through a proxy
    let lambda_runtime_client = Arc::new(Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(10))
        .tcp_keepalive(Duration::from_secs(60))
        .pool_idle_timeout(Duration::from_secs(300))  // Keep connections alive 5 min
        .pool_max_idle_per_host(10)
        .build()?);

    // Detect deployment context once and dispatch the matching registration
    // schema. Standard Lambda subscribes to INVOKE+SHUTDOWN; Lambda Managed
    // Instances subscribes to SHUTDOWN only (AWS rejects INVOKE on LMI).
    // See LMI_SUPPORT.md §3.
    let deployment = config::deployment::detect();
    let schema = runtime::schema_for(deployment);

    let (registration, extension_id) = runtime::register_extension(
        &lambda_runtime_client,
        EXTENSION_NAME,
        schema,
    )
    .await?;
    let _ = REGISTRATION.set((Arc::clone(&lambda_runtime_client), extension_id.clone()));
    Ok((lambda_runtime_client, extension_id, registration))
}

/// Initialize agent telemetry IPC channel
async fn initialize_agent_telemetry_ipc_channel(
) -> Result<mpsc::Receiver<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>> {
    match agent::ipc::init_telemetry_channel().await {
        Ok(rx) => {
            debug!(
                "Agent telemetry channel initialized, listening on pipe: {}",
                agent::ipc::TELEMETRY_NAMED_PIPE_PATH
            );
            Ok(rx)
        }
        Err(e) => {
            error!(
                "FATAL: Failed to initialize agent telemetry pipe: {}. Exiting.",
                e
            );
            Err(Box::new(e))
        }
    }
}

/// A failed pipe must not fail init: after registration that would hang Lambda's init, so run without agent data instead.
fn start_agent_collector_if_pipe_ready(
    pipe: Result<mpsc::Receiver<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>>,
    deployment: config::deployment::DeploymentContext,
) -> bool {
    match pipe {
        Ok(receiver) => {
            start_agent_payload_collector_background_task(receiver, deployment);
            true
        }
        Err(e) => {
            error!("Agent payload pipe unavailable: {e}. No agent data will be sent; the function is not affected.");
            false
        }
    }
}

/// Start agent payload collector as background task with request handling
fn start_agent_payload_collector_background_task(
    agent_telemetry_rx: mpsc::Receiver<Vec<u8>>,
    deployment: config::deployment::DeploymentContext,
) {
    start_concurrent_agent_payload_collector(agent_telemetry_rx, deployment);
}

/// Channel-based agent payload collector with immediate processing and notification.
/// `deployment` (Copy) selects the routing strategy: Normal uses the active-request global,
/// LMI routes each payload by its own embedded `aws.requestId` (NR-579361).
fn start_concurrent_agent_payload_collector(
    mut receiver: mpsc::Receiver<Vec<u8>>,
    deployment: config::deployment::DeploymentContext,
) {
    tokio::spawn(async move {
        debug!("Agent payload collector started - continuously listening for agent payloads");
        let mut payload_count = 0;

        while let Some(payload_bytes) = receiver.recv().await {
            payload_count += 1;

            debug!(
                "Received agent payload #{} ({} bytes) - routing to active request",
                payload_count,
                payload_bytes.len()
            );

            if payload_count <= 5 {
                // Print complete payload with escaped newlines to prevent log corruption
                let full_payload = String::from_utf8_lossy(&payload_bytes);
                let sanitized = full_payload.replace('\n', "\\n").replace('\r', "\\r");
                debug!("Agent Payload (complete): {}", sanitized);
            }

            // Route per deployment context: Normal → active-request global (2.4.1);
            // LMI → the payload's own embedded aws.requestId (NR-579361, race-free).
            request::route_payload_to_request_buffer(payload_bytes, deployment).await;
        }

        debug!("Agent payload collector channel closed. No more agent payloads will be received");
    });
}

/// Perform extension shutdown cleanup
async fn perform_extension_shutdown_cleanup(total_events_processed: u32) {
    info!(
        "New Relic Extension shutting down after {} events",
        total_events_processed
    );
}
