// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

pub mod circuit_breaker;
pub mod composition;
mod description;
pub mod policies;
pub mod policy;
pub mod rate_limiter;
mod resilience;

// Re-export key types for convenience
pub use circuit_breaker::{
    circuit_breaker, retry, CircuitBreaker, CircuitBreakerConfigError, FailureHealth, OnRefusal,
    Retry,
};
pub use composition::{
    compose_effect_controls, BuiltinControlContribution, BuiltinControlFamily,
    ControlCompositionError,
};
pub use description::{BuiltinControlDescription, BuiltinSettingRow};
pub use policies::ControlPolicies;
pub use rate_limiter::{rate_limit, RateLimiter, RateLimiterMiddleware};
pub use resilience::ControlConfigurationError;
pub(in crate::middleware::control) use resilience::EffectResilienceMiddleware;

#[cfg(test)]
#[derive(Debug, Default)]
pub(in crate::middleware::control) struct CapturedRecords(
    std::sync::Mutex<Vec<obzenflow_core::event::observability::ObservationRecord>>,
);

#[cfg(test)]
impl obzenflow_core::event::observability::ObservationRecorder for CapturedRecords {
    fn observe(&self, record: obzenflow_core::event::observability::ObservationRecord) {
        self.0.lock().unwrap().push(record);
    }
}

#[cfg(test)]
impl CapturedRecords {
    pub(in crate::middleware::control) fn records(
        &self,
    ) -> Vec<obzenflow_core::event::observability::ObservationRecord> {
        self.0.lock().unwrap().clone()
    }
}
