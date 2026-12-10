// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// src/agent/mod.rs
pub mod batch;
pub mod ipc;
pub mod payload;

#[cfg(test)]
mod batch_tests;
#[cfg(test)]
mod ipc_tests;
#[cfg(test)]
mod payload_tests;
