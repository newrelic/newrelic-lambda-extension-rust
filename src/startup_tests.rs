use super::*;
use crate::config::deployment::{DeploymentContext, TelemetryMode};

const NORMAL: DeploymentContext = DeploymentContext::Normal { mode: TelemetryMode::Serverless };

#[tokio::test]
async fn agent_collector_is_not_started_when_the_agent_pipe_failed() {
    let failed: Result<mpsc::Receiver<Vec<u8>>, Box<dyn std::error::Error + Send + Sync>> = Err("mkfifo failed".into());

    assert!(!start_agent_collector_if_pipe_ready(failed, NORMAL));
}

#[tokio::test]
async fn agent_collector_is_started_when_the_agent_pipe_is_ready() {
    let (_sender, receiver) = mpsc::channel(1);

    assert!(start_agent_collector_if_pipe_ready(Ok(receiver), NORMAL));
}
