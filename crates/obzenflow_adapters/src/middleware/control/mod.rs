// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

pub mod circuit_breaker;
pub mod composition;
mod description;
pub mod policy;
pub mod rate_limiter;
pub mod registry;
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
pub use rate_limiter::{rate_limit, RateLimiter, RateLimiterMiddleware};
pub(crate) use registry::{describe_unit, ControlPolicySamples, PendingControlRegistration};
pub use registry::{ControlPolicies, ControlPolicyTelemetryRegistry};
pub use resilience::ControlConfigurationError;
pub(in crate::middleware::control) use resilience::EffectResilienceMiddleware;
