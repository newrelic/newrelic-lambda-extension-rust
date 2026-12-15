// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! New Relic Lambda Extension Credentials Module
//! 
//! This module provides functionality to fetch the New Relic license key from:
//! - Environment variables (NEW_RELIC_LICENSE_KEY)
//! - AWS Secrets Manager (via NEW_RELIC_LICENSE_KEY_SECRET env var or configuration)
//! - AWS Systems Manager Parameter Store (via NEW_RELIC_LICENSE_KEY_SSM_PARAMETER_NAME env var or configuration)

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use aws_config::{BehaviorVersion, Region, SdkConfig};
use aws_sdk_secretsmanager::Client as SecretsManagerClient;
use aws_sdk_ssm::Client as SsmClient;
use serde::{Deserialize, Serialize};
use std::sync::OnceLock;
use tracing::{debug, info, warn};
use crate::config::Configuration;
use crate::newrelic::client::error_chain;

pub(crate) const SYSTEM_BUNDLE_PATHS: &[&str] = &[
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/ssl/cert.pem",
];

pub(crate) const MERGED_BUNDLE_PATH: &str = "/tmp/nr_ca_bundle.pem";

/// If `SSL_CERT_FILE` is set, merge the system CA bundle with its contents and
/// point `SSL_CERT_FILE` at the merged file so all TLS clients (including the
/// AWS SDK) trust both AWS root CAs and the custom proxy CA.
pub(crate) fn merge_ca_bundle_if_needed() {
    let custom_path = match std::env::var("SSL_CERT_FILE") {
        Ok(v) if !v.is_empty() => v,
        _ => return,
    };

    // Idempotency: already merged on a previous call
    if custom_path == MERGED_BUNDLE_PATH {
        return;
    }

    let system_bundle = SYSTEM_BUNDLE_PATHS.iter().find_map(|p| std::fs::read(p).ok());
    let system_bundle = match system_bundle {
        Some(b) => b,
        None => {
            warn!("SSL_CERT_FILE is set but no system CA bundle found; unsetting SSL_CERT_FILE so AWS SDK uses default resolver");
            std::env::remove_var("SSL_CERT_FILE");
            return;
        }
    };

    let custom_certs = match std::fs::read(&custom_path) {
        Ok(b) => b,
        Err(e) => {
            warn!("SSL_CERT_FILE='{}' could not be read: {}; unsetting SSL_CERT_FILE so AWS SDK uses system CAs", custom_path, e);
            std::env::remove_var("SSL_CERT_FILE");
            return;
        }
    };

    if !custom_certs.windows(27).any(|w| w == b"-----BEGIN CERTIFICATE-----") {
        warn!("SSL_CERT_FILE='{}' doesn't look like PEM — skipping merge", custom_path);
        std::env::remove_var("SSL_CERT_FILE");
        return;
    }

    let mut merged = system_bundle;
    merged.extend_from_slice(b"\n\n");
    merged.extend_from_slice(&custom_certs);

    let tmp_path = format!("{}.tmp", MERGED_BUNDLE_PATH);
    match std::fs::write(&tmp_path, &merged) {
        Ok(()) => match std::fs::rename(&tmp_path, MERGED_BUNDLE_PATH) {
            Ok(()) => {
                std::env::set_var("SSL_CERT_FILE", MERGED_BUNDLE_PATH);
                info!("SSL_CERT_FILE: merged system CA bundle with '{}' into '{}'", custom_path, MERGED_BUNDLE_PATH);
            }
            Err(e) => {
                warn!("Failed to rename temp CA bundle to '{}': {}; unsetting SSL_CERT_FILE so AWS SDK uses system CAs", MERGED_BUNDLE_PATH, e);
                let _ = std::fs::remove_file(&tmp_path);
                std::env::remove_var("SSL_CERT_FILE");
            }
        },
        Err(e) => {
            warn!("Failed to write merged CA bundle to '{}': {}; unsetting SSL_CERT_FILE so AWS SDK uses system CAs", tmp_path, e);
            std::env::remove_var("SSL_CERT_FILE");
        }
    }
}

/// License key secret structure for JSON parsing
#[derive(Debug, Serialize, Deserialize)]
struct LicenseKeySecret {
    #[serde(rename = "LicenseKey")]
    license_key: String,
}

/// Trait for Secrets Manager operations (for testing/mocking)
#[async_trait]
trait SecretsManagerAPI {
    async fn get_secret_value(&self, secret_id: &str) -> Result<String>;
}

/// Trait for SSM operations (for testing/mocking)
#[async_trait]
trait SsmAPI {
    async fn get_parameter(&self, parameter_name: &str) -> Result<String>;
}

/// Default Secrets Manager implementation
struct DefaultSecretsManager {
    client: SecretsManagerClient,
}

impl DefaultSecretsManager {
    fn new(client: SecretsManagerClient) -> Self {
        Self { client }
    }
}

#[async_trait]
impl SecretsManagerAPI for DefaultSecretsManager {
    async fn get_secret_value(&self, secret_id: &str) -> Result<String> {
        let response = self
            .client
            .get_secret_value()
            .secret_id(secret_id)
            .send()
            .await?;

        response
            .secret_string()
            .ok_or_else(|| anyhow!("Secret string not found"))
            .map(|s| s.to_string())
    }
}

/// Default SSM implementation
struct DefaultSsm {
    client: SsmClient,
}

impl DefaultSsm {
    fn new(client: SsmClient) -> Self {
        Self { client }
    }
}

#[async_trait]
impl SsmAPI for DefaultSsm {
    async fn get_parameter(&self, parameter_name: &str) -> Result<String> {
        let response = self
            .client
            .get_parameter()
            .name(parameter_name)
            .with_decryption(true)
            .send()
            .await?;

        response
            .parameter()
            .and_then(|p| p.value())
            .ok_or_else(|| anyhow!("Parameter value not found"))
            .map(|s| s.to_string())
    }
}

/// Region of an ARN (`arn:<partition>:<service>:<region>:<account>:<resource>`) of `service`.
/// None for a plain name, an ARN of another service or a malformed ARN. Any partition is accepted
/// (`aws`, `aws-cn`, `aws-us-gov`): the SDK resolves the partition's endpoint from the region.
pub(crate) fn arn_region<'a>(id: &'a str, service: &str) -> Option<&'a str> {
    let mut parts = id.splitn(6, ':');
    let (prefix, partition, arn_service, region, account, resource) = (
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
        parts.next()?,
    );
    let region_ok = !region.is_empty()
        && region
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if prefix != "arn"
        || partition.is_empty()
        || arn_service != service
        || !region_ok
        || account.is_empty()
        || resource.is_empty()
    {
        return None;
    }
    Some(region)
}

/// Region of `id` when it is an ARN in a region other than `client_region`. Secrets Manager and SSM
/// only find a secret/parameter through the endpoint of its own region, so such an ARN needs its own client.
pub(crate) fn cross_region<'a>(
    id: &'a str,
    service: &str,
    client_region: Option<&str>,
) -> Option<&'a str> {
    arn_region(id, service).filter(|r| Some(*r) != client_region)
}

/// Secrets Manager client for `secret_id`: `default` for a name or a same-region ARN,
/// else a client with the same settings (no retries, credentials) for the ARN's region.
pub(crate) fn secrets_manager_client_for(
    sdk_config: &SdkConfig,
    default: &SecretsManagerClient,
    secret_id: &str,
) -> SecretsManagerClient {
    match cross_region(
        secret_id,
        "secretsmanager",
        sdk_config.region().map(Region::as_ref),
    ) {
        Some(region) => {
            debug!(
                "Secret ARN is in region {}, using a Secrets Manager client for that region",
                region
            );
            let conf = aws_sdk_secretsmanager::config::Builder::from(sdk_config)
                .region(Region::new(region.to_string()))
                .build();
            SecretsManagerClient::from_conf(conf)
        }
        None => default.clone(),
    }
}

/// SSM client for `parameter_name`: `default` for a name or a same-region ARN,
/// else a client with the same settings (no retries, credentials) for the ARN's region.
pub(crate) fn ssm_client_for(
    sdk_config: &SdkConfig,
    default: &SsmClient,
    parameter_name: &str,
) -> SsmClient {
    match cross_region(
        parameter_name,
        "ssm",
        sdk_config.region().map(Region::as_ref),
    ) {
        Some(region) => {
            debug!(
                "SSM parameter ARN is in region {}, using an SSM client for that region",
                region
            );
            let conf = aws_sdk_ssm::config::Builder::from(sdk_config)
                .region(Region::new(region.to_string()))
                .build();
            SsmClient::from_conf(conf)
        }
        None => default.clone(),
    }
}

/// Global AWS configuration and clients
struct AwsClients {
    sdk_config: SdkConfig,
    secrets_manager: DefaultSecretsManager,
    ssm: DefaultSsm,
}

static AWS_CLIENTS: OnceLock<AwsClients> = OnceLock::new();

/// Default secret ID for license key
const DEFAULT_SECRET_ID: &str = "NEW_RELIC_LICENSE_KEY";

/// Environment variable names for AWS credential sources
const ENV_LICENSE_KEY_SECRET: &str = "NEW_RELIC_LICENSE_KEY_SECRET";
const ENV_LICENSE_KEY_SSM_PARAMETER: &str = "NEW_RELIC_LICENSE_KEY_SSM_PARAMETER_NAME";

/// Initialize AWS clients with maximum performance optimizations
async fn initialize_aws_clients() -> Result<()> {
    use std::time::Duration;
    
    if std::env::var("AWS_LAMBDA_RUNTIME_API").is_err() {
        return Err(anyhow!("Not in AWS Lambda environment, skipping AWS client initialization"));
    }

    merge_ca_bundle_if_needed();

    let config_future = tokio::spawn(async {
        aws_config::defaults(BehaviorVersion::latest())
            .retry_config(aws_config::retry::RetryConfig::disabled())
            .load()
            .await
    });
    
    let config = tokio::time::timeout(
        Duration::from_millis(1000),
        config_future
    ).await
    .map_err(|_| anyhow!("AWS config initialization timeout (1s)"))?
    .map_err(|e| anyhow!("AWS config failed: {}", e))?;
    
    let (secrets_result, ssm_result) = tokio::join!(
        tokio::spawn({
            let config = config.clone();
            async move { SecretsManagerClient::new(&config) }
        }),
        tokio::spawn({
            let config = config.clone();
            async move { SsmClient::new(&config) }
        })
    );
    
    let secrets_manager = secrets_result.map_err(|e| anyhow!("Secrets Manager client failed: {}", e))?;
    let ssm = ssm_result.map_err(|e| anyhow!("SSM client failed: {}", e))?;
    
    let clients = AwsClients {
        sdk_config: config,
        secrets_manager: DefaultSecretsManager::new(secrets_manager),
        ssm: DefaultSsm::new(ssm),
    };
    
    AWS_CLIENTS.set(clients).map_err(|_| anyhow!("Failed to store AWS clients"))?;
    
    Ok(())
}

/// Get the AWS clients (will initialize if needed)
async fn get_aws_clients() -> Result<&'static AwsClients> {
    if let Some(clients) = AWS_CLIENTS.get() {
        return Ok(clients);
    }
    
    initialize_aws_clients().await?;
    AWS_CLIENTS.get().ok_or_else(|| anyhow!("AWS clients not initialized"))
}

/// Decode license key from JSON string
pub(crate) fn decode_license_key(raw_json: &str) -> Result<String> {
    // Do not propagate serde's error as-is: for a quoted/numeric secret its message
    // echoes the offending value (the license key itself). "missing field" never does.
    let secret: LicenseKeySecret = serde_json::from_str(raw_json).map_err(|e| {
        let msg = e.to_string();
        if msg.starts_with("missing field") {
            anyhow!("malformed license key secret ({msg})")
        } else {
            anyhow!("malformed license key secret (JSON {:?} error at line {} column {})", e.classify(), e.line(), e.column())
        }
    })?;
    // A trailing newline/space in the stored secret would otherwise break every HTTP header.
    let secret = LicenseKeySecret { license_key: secret.license_key.trim().to_string() };

    if secret.license_key.is_empty() {
        return Err(anyhow!("malformed license key secret; missing LicenseKey attribute"));
    }
    
    Ok(secret.license_key)
}

/// Try to get license key from Secrets Manager
async fn try_license_key_from_secret(secret_id: &str) -> Result<String> {
    let clients = get_aws_clients().await
        .map_err(|_| anyhow!("Secrets Manager client not initialized"))?;
    

    
    let client = secrets_manager_client_for(
        &clients.sdk_config,
        &clients.secrets_manager.client,
        secret_id,
    );
    let secret_string = DefaultSecretsManager::new(client)
        .get_secret_value(secret_id)
        .await?;
    
    let license_key = decode_license_key(&secret_string)?;
    

    
    Ok(license_key)
}

/// Try to get license key from SSM Parameter Store
async fn try_license_key_from_ssm_parameter(parameter_name: &str) -> Result<String> {
    let clients = get_aws_clients().await
        .map_err(|_| anyhow!("SSM client not initialized"))?;
    

    
    let client = ssm_client_for(&clients.sdk_config, &clients.ssm.client, parameter_name);
    let parameter_value = DefaultSsm::new(client)
        .get_parameter(parameter_name)
        .await?
        .trim()
        .to_string();



    Ok(parameter_value)
}

/// Log the real cause when a configured secret/parameter fails: the caller only reports
/// "no license key" and runs in no-op mode. The error never contains the secret value.
pub(crate) fn warn_on_failure(result: Result<String>, source: &str) -> Result<String> {
    if let Err(e) = &result {
        warn!(
            "Failed to get the New Relic license key from {}: {}",
            source,
            error_chain(e.as_ref())
        );
    }
    result
}

/// Get New Relic license key from AWS sources only This function is called only when environment variables are not available.
pub async fn get_new_relic_license_key(conf: &Configuration) -> Result<String> {
    if let Err(e) = initialize_aws_clients().await {
        warn!("Failed to initialize AWS clients: {}. Skipping AWS credential sources.", e);
        return Err(anyhow!("Failed to initialize AWS clients"));
    }
    
    if let Ok(secret_name_or_arn) = std::env::var(ENV_LICENSE_KEY_SECRET) {
        if !secret_name_or_arn.is_empty() {
            debug!("Using NEW_RELIC_LICENSE_KEY_SECRET environment variable to fetch from Secrets Manager: {}", secret_name_or_arn);
            return warn_on_failure(
                try_license_key_from_secret(&secret_name_or_arn).await,
                ENV_LICENSE_KEY_SECRET,
            );
        }
    }
    
    if let Ok(parameter_name_or_arn) = std::env::var(ENV_LICENSE_KEY_SSM_PARAMETER) {
        if !parameter_name_or_arn.is_empty() {
            debug!("Using NEW_RELIC_LICENSE_KEY_SSM_PARAMETER_NAME environment variable to fetch from SSM: {}", parameter_name_or_arn);
            return warn_on_failure(
                try_license_key_from_ssm_parameter(&parameter_name_or_arn).await,
                ENV_LICENSE_KEY_SSM_PARAMETER,
            );
        }
    }
    
    let secret_id = &conf.license_key_secret_id;
    if !secret_id.is_empty() {

        return warn_on_failure(
            try_license_key_from_secret(secret_id).await,
            "the configured Secrets Manager secret",
        );
    }
    
    let parameter_name = &conf.license_key_ssm_parameter_name;
    if !parameter_name.is_empty() {

        return warn_on_failure(
            try_license_key_from_ssm_parameter(parameter_name).await,
            "the configured SSM parameter",
        );
    }
    

    
    if let Ok(license_key) = try_license_key_from_secret(DEFAULT_SECRET_ID).await {
        return Ok(license_key);
    }
    
    if let Ok(license_key) = try_license_key_from_ssm_parameter(DEFAULT_SECRET_ID).await {
        return Ok(license_key);
    }
    
    Err(anyhow!("No license key found from any AWS source"))
}