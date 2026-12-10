use super::*;
use crate::config::deployment::{DeploymentContext, TelemetryMode};

const NORMAL: DeploymentContext = DeploymentContext::Normal {
    mode: TelemetryMode::Serverless,
};

#[tokio::test]
async fn agent_collector_is_not_started_when_the_agent_pipe_failed() {
    let failed: Result<mpsc::Receiver<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>> =
        Err("mkfifo failed".into());

    assert!(!start_agent_collector_if_pipe_ready(failed, NORMAL));
}

#[tokio::test]
async fn agent_collector_is_started_when_the_agent_pipe_is_ready() {
    let (_sender, receiver) = mpsc::channel(1);

    assert!(start_agent_collector_if_pipe_ready(Ok(receiver), NORMAL));
}

// ---- extension survival: registration reuse and the stay-alive fallback ----
use serial_test::serial;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn trace_logs() -> (
    crate::log_hygiene_local_tests::Buf,
    tracing::subscriber::DefaultGuard,
) {
    let buf = crate::log_hygiene_local_tests::Buf::default();
    let sub = tracing_subscriber::fmt()
        .with_writer(buf.clone())
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .finish();
    (buf, tracing::subscriber::set_default(sub))
}

#[tokio::test]
#[serial]
async fn stay_alive_survives_a_failed_registration_then_registers_once_and_serves_next_until_shutdown(
) {
    assert!(
        REGISTRATION.get().is_none(),
        "no other test may register before this one"
    );
    let (_logs, _guard) = trace_logs();
    let prev = std::env::var("AWS_LAMBDA_RUNTIME_API").ok();

    // Phase 1: Lambda rejects registration. The fallback must log and return, never panic or hang.
    let rejecting = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/2020-01-01/extension/register"))
        .respond_with(ResponseTemplate::new(403).set_body_string("not allowed"))
        .mount(&rejecting)
        .await;
    std::env::set_var("AWS_LAMBDA_RUNTIME_API", rejecting.address().to_string());
    stay_alive_until_shutdown().await;
    assert!(
        REGISTRATION.get().is_none(),
        "a rejected registration must not be remembered"
    );

    // Phase 2: registration works. `/next` fails once (must back off, not spin), then SHUTDOWN arrives.
    let lambda = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/2020-01-01/extension/register"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("Lambda-Extension-Identifier", "ext-id-1")
                .set_body_json(serde_json::json!({"functionName": "f", "functionVersion": "$LATEST", "accountId": "123456789012"})),
        )
        .expect(1) // registering twice would be rejected by real Lambda
        .mount(&lambda)
        .await;
    Mock::given(method("GET"))
        .and(path("/2020-01-01/extension/event/next"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .up_to_n_times(1)
        .mount(&lambda)
        .await;
    Mock::given(method("GET"))
        .and(path("/2020-01-01/extension/event/next"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"eventType": "SHUTDOWN", "shutdownReason": "spindown", "deadlineMs": 1})))
        .mount(&lambda)
        .await;
    std::env::set_var("AWS_LAMBDA_RUNTIME_API", lambda.address().to_string());

    let started = std::time::Instant::now();
    stay_alive_until_shutdown().await;
    assert!(
        started.elapsed() >= Duration::from_millis(450),
        "the failed /next must be followed by a wait, not an immediate retry"
    );

    // The remembered registration is reused: no second register call (the mock above expects exactly one).
    let (_client, id) = registered_client()
        .await
        .expect("reuses the stored registration");
    assert_eq!(id, "ext-id-1");

    match prev {
        Some(v) => std::env::set_var("AWS_LAMBDA_RUNTIME_API", v),
        None => std::env::remove_var("AWS_LAMBDA_RUNTIME_API"),
    }
}
