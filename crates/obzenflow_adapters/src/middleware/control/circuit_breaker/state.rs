// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::event::payloads::execution_payload::CircuitState as RecordedCircuitState;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;

/// Circuit breaker states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum CircuitState {
    /// Normal operation - requests pass through.
    Closed = 0,
    /// Circuit is open - requests are rejected.
    Open = 1,
    /// Testing if the circuit can be closed - limited requests allowed.
    HalfOpen = 2,
}

impl From<u8> for CircuitState {
    fn from(value: u8) -> Self {
        match value {
            0 => CircuitState::Closed,
            1 => CircuitState::Open,
            2 => CircuitState::HalfOpen,
            _ => CircuitState::Closed,
        }
    }
}

#[derive(Debug)]
pub(crate) struct CircuitBreakerStateView {
    pub(super) state: Arc<AtomicU8>,
}

impl CircuitBreakerStateView {
    pub(crate) fn state(&self) -> RecordedCircuitState {
        CircuitState::from(self.state.load(Ordering::SeqCst)).into()
    }

    pub(crate) fn is_open(&self) -> bool {
        self.state() == RecordedCircuitState::Open
    }
}

impl From<CircuitState> for RecordedCircuitState {
    fn from(state: CircuitState) -> Self {
        match state {
            CircuitState::Closed => Self::Closed,
            CircuitState::Open => Self::Open,
            CircuitState::HalfOpen => Self::HalfOpen,
        }
    }
}
