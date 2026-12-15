// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Tests for `send::circuit_breaker`: giving back a probe that never ran, and reading N from the
//! environment.

use super::*;
use serial_test::serial;

fn fail_n(b: &ConsecutiveFailureBreaker, kind: SendKind, n: u32) {
    for _ in 0..n {
        b.record_result(kind, SendPermit::Normal, SendOutcome::Failure);
    }
}

// --- release_probe ---

#[test]
fn released_probe_goes_back_to_open_and_is_offered_again_at_once() {
    let b = ConsecutiveFailureBreaker::new(2);
    fail_n(&b, SendKind::Logs, 2);
    for _ in 0..4 {
        assert!(b.allow_send(SendKind::Logs).is_none());
    }
    assert!(b.allow_send(SendKind::Logs).is_some(), "the probe");
    assert_eq!(b.state(SendKind::Logs), BreakerState::HalfOpen);

    b.release_probe(SendKind::Logs, SendPermit::Probe);

    assert_eq!(b.state(SendKind::Logs), BreakerState::Open);
    assert!(b.allow_send(SendKind::Logs).is_some(), "no new 2N wait after a probe that never ran");
}

#[test]
fn release_probe_does_nothing_unless_half_open() {
    let b = ConsecutiveFailureBreaker::new(2);
    b.release_probe(SendKind::Logs, SendPermit::Probe);
    assert_eq!(b.state(SendKind::Logs), BreakerState::Closed);

    fail_n(&b, SendKind::Logs, 2);
    b.release_probe(SendKind::Logs, SendPermit::Probe);
    assert_eq!(b.state(SendKind::Logs), BreakerState::Open);
    assert!(b.allow_send(SendKind::Logs).is_none(), "still waiting out the 2N window");
}

#[test]
fn a_released_probe_that_then_succeeds_closes_the_breaker() {
    let b = ConsecutiveFailureBreaker::new(1);
    fail_n(&b, SendKind::ApmCollector, 1);
    for _ in 0..2 {
        assert!(b.allow_send(SendKind::ApmCollector).is_none());
    }
    assert!(b.allow_send(SendKind::ApmCollector).is_some());
    b.release_probe(SendKind::ApmCollector, SendPermit::Probe);

    assert_eq!(b.allow_send(SendKind::ApmCollector), Some(SendPermit::Probe), "probe offered again");
    b.record_result(SendKind::ApmCollector, SendPermit::Probe, SendOutcome::Success);

    assert_eq!(b.state(SendKind::ApmCollector), BreakerState::Closed);
}

#[test]
fn release_probe_only_affects_the_kind_it_is_given() {
    let b = ConsecutiveFailureBreaker::new(1);
    fail_n(&b, SendKind::Logs, 1);
    fail_n(&b, SendKind::MetricApi, 1);

    b.release_probe(SendKind::MetricApi, SendPermit::Probe);

    assert_eq!(b.state(SendKind::Logs), BreakerState::Open);
    assert_eq!(b.state(SendKind::MetricApi), BreakerState::Open);
    assert!(b.allow_send(SendKind::Logs).is_none(), "Logs is still skipping");
}

// --- only the probe resolves HalfOpen ---

/// Send A starts while Closed; the breaker then opens and lets probe B through.
/// Returns (A's permit, B's permit).
fn late_send_and_probe(b: &ConsecutiveFailureBreaker) -> (SendPermit, SendPermit) {
    let kind = SendKind::MetricApi;
    let a = b.allow_send(kind).expect("send A, while Closed");
    fail_n(b, kind, 2);
    for _ in 0..4 {
        assert!(b.allow_send(kind).is_none());
    }
    let probe = b.allow_send(kind).expect("probe B");
    assert_eq!(b.state(kind), BreakerState::HalfOpen);
    (a, probe)
}

#[test]
fn a_late_success_from_an_older_send_does_not_close_a_half_open_breaker() {
    let b = ConsecutiveFailureBreaker::new(2);
    let (a, probe) = late_send_and_probe(&b);

    b.record_result(SendKind::MetricApi, a, SendOutcome::Success);
    assert_eq!(b.state(SendKind::MetricApi), BreakerState::HalfOpen, "B is still in flight");

    b.record_result(SendKind::MetricApi, probe, SendOutcome::Success);
    assert_eq!(b.state(SendKind::MetricApi), BreakerState::Closed);
}

#[test]
fn a_late_failure_from_an_older_send_does_not_reopen_a_half_open_breaker() {
    let b = ConsecutiveFailureBreaker::new(2);
    let (a, probe) = late_send_and_probe(&b);

    b.record_result(SendKind::MetricApi, a, SendOutcome::Failure);
    assert_eq!(b.state(SendKind::MetricApi), BreakerState::HalfOpen, "B's result still counts");

    b.record_result(SendKind::MetricApi, probe, SendOutcome::Success);
    assert_eq!(b.state(SendKind::MetricApi), BreakerState::Closed);
}

#[test]
fn releasing_an_older_send_does_not_give_back_the_probe() {
    let b = ConsecutiveFailureBreaker::new(2);
    let (a, _probe) = late_send_and_probe(&b);

    b.release_probe(SendKind::MetricApi, a);
    assert_eq!(b.state(SendKind::MetricApi), BreakerState::HalfOpen);
}

// --- poisoned lock ---

#[test]
fn a_poisoned_lock_does_not_panic_the_breaker() {
    let b = std::sync::Arc::new(ConsecutiveFailureBreaker::new(1));
    let poisoner = b.clone();
    let _ = std::thread::spawn(move || {
        let _guard = poisoner.state.lock().unwrap();
        panic!("poison the breaker lock");
    })
    .join();
    assert!(b.state.is_poisoned());

    assert!(b.allow_send(SendKind::Logs).is_some());
    b.record_result(SendKind::Logs, SendPermit::Normal, SendOutcome::Failure);
    assert_eq!(b.state(SendKind::Logs), BreakerState::Open);
    b.release_probe(SendKind::Logs, SendPermit::Probe);
}

// --- threshold from the environment ---

#[test]
#[serial]
fn threshold_from_env_reads_the_variable_and_falls_back_to_the_default() {
    let saved = std::env::var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR).ok();

    std::env::remove_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR);
    assert_eq!(threshold_from_env(10), 10, "unset: the tier default");

    std::env::set_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR, "3");
    assert_eq!(threshold_from_env(10), 3, "set: the variable wins");

    std::env::set_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR, "not-a-number");
    assert_eq!(threshold_from_env(5), 5, "invalid: the tier default");

    match saved {
        Some(v) => std::env::set_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR, v),
        None => std::env::remove_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR),
    }
}

#[test]
#[serial]
fn the_default_tier_breaker_built_from_the_environment_uses_n_10_when_unset() {
    let saved = std::env::var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR).ok();
    std::env::remove_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR);

    let b = ConsecutiveFailureBreaker::from_env(DEFAULT_THRESHOLD_DEFAULT);
    fail_n(&b, SendKind::ApmCollector, 9);
    assert_eq!(b.state(SendKind::ApmCollector), BreakerState::Closed, "9 failures are not enough");
    fail_n(&b, SendKind::ApmCollector, 1);
    assert_eq!(b.state(SendKind::ApmCollector), BreakerState::Open, "the 10th opens it");

    if let Some(v) = saved {
        std::env::set_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR, v);
    }
}

#[test]
#[serial]
fn the_tier_sets_the_default_threshold_and_the_variable_still_overrides_it() {
    let saved = std::env::var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR).ok();
    std::env::remove_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR);

    let high = ConsecutiveFailureBreaker::for_tier(crate::send::SendTier::High);
    fail_n(&high, SendKind::MetricApi, 4);
    assert_eq!(high.state(SendKind::MetricApi), BreakerState::Closed, "high tier: 4 failures are not enough");
    fail_n(&high, SendKind::MetricApi, 1);
    assert_eq!(high.state(SendKind::MetricApi), BreakerState::Open, "high tier: the 5th opens it");

    let default = ConsecutiveFailureBreaker::for_tier(crate::send::SendTier::Default);
    assert_eq!(default.threshold(), 10);

    std::env::set_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR, "3");
    assert_eq!(ConsecutiveFailureBreaker::for_tier(crate::send::SendTier::High).threshold(), 3);

    match saved {
        Some(v) => std::env::set_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR, v),
        None => std::env::remove_var(CIRCUIT_BREAKER_THRESHOLD_ENV_VAR),
    }
}

// --- a probe's result counts once ---

#[test]
fn a_probe_result_recorded_again_after_the_breaker_closed_is_ignored() {
    let b = ConsecutiveFailureBreaker::new(2);
    fail_n(&b, SendKind::ApmCollector, 2);
    for _ in 0..4 {
        assert!(b.allow_send(SendKind::ApmCollector).is_none());
    }
    assert_eq!(b.allow_send(SendKind::ApmCollector), Some(SendPermit::Probe));
    b.record_result(SendKind::ApmCollector, SendPermit::Probe, SendOutcome::Success);
    assert_eq!(b.state(SendKind::ApmCollector), BreakerState::Closed);

    // A second upload of the same invoke reports against the same permit.
    b.record_result(SendKind::ApmCollector, SendPermit::Probe, SendOutcome::Failure);
    b.record_result(SendKind::ApmCollector, SendPermit::Normal, SendOutcome::Failure);

    assert_eq!(b.state(SendKind::ApmCollector), BreakerState::Closed, "one real failure of N=2 must not open it");
}

#[test]
fn a_probe_result_recorded_again_after_the_breaker_reopened_does_not_restart_the_wait() {
    let b = ConsecutiveFailureBreaker::new(1);
    fail_n(&b, SendKind::Logs, 1);
    for _ in 0..2 {
        assert!(b.allow_send(SendKind::Logs).is_none());
    }
    assert_eq!(b.allow_send(SendKind::Logs), Some(SendPermit::Probe));
    b.record_result(SendKind::Logs, SendPermit::Probe, SendOutcome::Failure);
    assert!(b.allow_send(SendKind::Logs).is_none(), "skip 1 of 2N");

    b.record_result(SendKind::Logs, SendPermit::Probe, SendOutcome::Failure); // stale duplicate

    assert!(b.allow_send(SendKind::Logs).is_none(), "skip 2 of 2N");
    assert_eq!(b.allow_send(SendKind::Logs), Some(SendPermit::Probe), "the wait was not restarted");
}

#[test]
fn an_unsettled_probe_blocks_every_other_send_until_it_is_released() {
    let b = ConsecutiveFailureBreaker::new(1);
    fail_n(&b, SendKind::MetricApi, 1);
    for _ in 0..2 {
        b.allow_send(SendKind::MetricApi);
    }
    let probe = b.allow_send(SendKind::MetricApi).expect("the probe");
    for _ in 0..5 {
        assert!(b.allow_send(SendKind::MetricApi).is_none(), "HalfOpen refuses all but the probe");
    }
    b.release_probe(SendKind::MetricApi, probe);
    assert!(b.allow_send(SendKind::MetricApi).is_some(), "released: offered again");
}

// --- skip window ---

fn with_skip_env<T>(value: Option<&str>, run: impl FnOnce() -> T) -> T {
    let saved = std::env::var(SKIP_WINDOW_ENV_VAR).ok();
    match value {
        Some(v) => std::env::set_var(SKIP_WINDOW_ENV_VAR, v),
        None => std::env::remove_var(SKIP_WINDOW_ENV_VAR),
    }
    let result = run();
    match saved {
        Some(v) => std::env::set_var(SKIP_WINDOW_ENV_VAR, v),
        None => std::env::remove_var(SKIP_WINDOW_ENV_VAR),
    }
    result
}

#[test]
#[serial]
fn the_skip_window_defaults_to_30_invokes_in_the_default_tier_and_15_in_the_high_tier() {
    with_skip_env(None, || {
        assert_eq!(ConsecutiveFailureBreaker::for_tier(crate::send::SendTier::Default).skip_window(), 30);
        assert_eq!(ConsecutiveFailureBreaker::for_tier(crate::send::SendTier::High).skip_window(), 15);
    });
}

#[test]
#[serial]
fn the_skip_variable_sets_the_window_and_a_bad_value_uses_the_tier_default() {
    let window = |value| with_skip_env(Some(value), || ConsecutiveFailureBreaker::for_tier(crate::send::SendTier::High).skip_window());
    assert_eq!(window("4"), 4);
    assert_eq!(window(" 7 "), 7);
    assert_eq!(window("0"), 1, "0 is raised to 1");
    assert_eq!(window(""), 15, "empty uses the tier default");
    assert_eq!(window("abc"), 15, "invalid uses the tier default");
    assert_eq!(window("-3"), 15);
}

#[test]
fn an_open_breaker_skips_exactly_the_configured_window_then_probes() {
    let b = ConsecutiveFailureBreaker::new(2).with_skip_window(3);
    fail_n(&b, SendKind::ApmCollector, 2);
    for skipped in 1..=3 {
        assert!(b.allow_send(SendKind::ApmCollector).is_none(), "skip {skipped} of 3");
    }
    assert_eq!(b.allow_send(SendKind::ApmCollector), Some(SendPermit::Probe));
}

#[test]
fn a_released_probe_keeps_the_configured_window_already_skipped() {
    let b = ConsecutiveFailureBreaker::new(1).with_skip_window(3);
    fail_n(&b, SendKind::Logs, 1);
    for _ in 0..3 {
        b.allow_send(SendKind::Logs);
    }
    let probe = b.allow_send(SendKind::Logs).expect("the probe");
    b.release_probe(SendKind::Logs, probe);
    assert!(b.allow_send(SendKind::Logs).is_some(), "offered again at once");
}
