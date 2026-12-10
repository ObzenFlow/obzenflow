// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::event::payloads::execution_payload::CircuitState as RecordedCircuitState;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;

/// Circuit breaker states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum CircuitState {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CircuitBreakerStateSnapshot {
    pub(crate) state: CircuitState,
    pub(crate) generation: u64,
}

pub(crate) trait CircuitBreakerStateView: Send + Sync + std::fmt::Debug {
    fn snapshot(&self) -> CircuitBreakerStateSnapshot;

    fn is_open(&self) -> bool {
        self.snapshot().state == CircuitState::Open
    }
}

#[derive(Debug)]
pub(crate) struct CircuitBreakerStateViewImpl {
    pub(super) state: Arc<AtomicU8>,
    pub(super) generation: Arc<AtomicU64>,
}

impl CircuitBreakerStateView for CircuitBreakerStateViewImpl {
    fn snapshot(&self) -> CircuitBreakerStateSnapshot {
        CircuitBreakerStateSnapshot {
            state: CircuitState::from(self.state.load(Ordering::SeqCst)),
            generation: self.generation.load(Ordering::SeqCst),
        }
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
