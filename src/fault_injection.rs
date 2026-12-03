// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Compiled only with `--features fault-injection` (never in release layers). A Lambda test sets
//! `NR_EXT_FAULT=panic@<n>` to panic the extension on its n-th event, or `task-panic@<n>` to panic a
//! spawned task, to prove that neither fails the customer's invocation.

pub fn maybe_inject(event_number: u32) {
    let Ok(spec) = std::env::var("NR_EXT_FAULT") else { return };
    let Some((kind, n)) = spec.split_once('@') else { return };
    if n.parse::<u32>().ok() != Some(event_number) {
        return;
    }
    match kind {
        // infallible: fault-injection test feature only, never compiled into release layers
        "panic" => panic!("injected extension panic (NR_EXT_FAULT)"),
        "task-panic" => {
            tokio::spawn(async {
                // infallible: fault-injection test feature only, never compiled into release layers
                panic!("injected task panic (NR_EXT_FAULT)")
            });
        }
        _ => {}
    }
}
