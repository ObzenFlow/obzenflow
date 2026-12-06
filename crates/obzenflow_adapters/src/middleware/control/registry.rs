// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! The policy instance of each protected unit of a flow, and the telemetry registry that the
//! metrics readout samples.

use super::circuit_breaker::{BreakerSample, CircuitBreakerMiddleware};
use super::rate_limiter::{LimiterSample, RateLimiterMiddleware};
use obzenflow_core::metrics::{ControlUnit, ControlUnitOwner};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

pub(crate) enum PendingControlRegistration {
    CircuitBreaker {
        unit: ControlUnit,
        policy: Arc<CircuitBreakerMiddleware>,
    },
    RateLimiter {
        unit: ControlUnit,
        policy: Arc<RateLimiterMiddleware>,
    },
}

impl PendingControlRegistration {
    pub(crate) fn unit(&self) -> &ControlUnit {
        match self {
            Self::CircuitBreaker { unit, .. } | Self::RateLimiter { unit, .. } => unit,
        }
    }
}

#[derive(Default)]
struct PolicyUnits {
    breakers: BTreeMap<ControlUnit, Arc<CircuitBreakerMiddleware>>,
    limiters: BTreeMap<ControlUnit, Arc<RateLimiterMiddleware>>,
}

pub(crate) fn describe_unit(unit: &ControlUnit) -> String {
    let owner = match &unit.owner {
        ControlUnitOwner::Stage(stage) => format!("stage {stage}"),
        ControlUnitOwner::Composite(composite) => format!("stage `{composite}`"),
    };
    match unit.surface.effect_type() {
        Some(effect_type) => format!(
            "the {} unit `{effect_type}` of {owner}",
            unit.surface.label()
        ),
        None => format!("the {} unit of {owner}", unit.surface.label()),
    }
}

#[doc(hidden)]
#[derive(Default)]
pub struct ControlPolicies {
    units: RwLock<PolicyUnits>,
}

impl ControlPolicies {
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn breaker(&self, unit: &ControlUnit) -> Option<Arc<CircuitBreakerMiddleware>> {
        let ControlUnitOwner::Composite(_) = unit.owner else {
            return None;
        };
        self.units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .breakers
            .get(unit)
            .cloned()
    }

    pub(crate) fn limiter(&self, unit: &ControlUnit) -> Option<Arc<RateLimiterMiddleware>> {
        let ControlUnitOwner::Composite(_) = unit.owner else {
            return None;
        };
        self.units
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .limiters
            .get(unit)
            .cloned()
    }

    pub(crate) fn commit_batch(
        &self,
        pending: Vec<PendingControlRegistration>,
        telemetry: Option<&ControlPolicyTelemetryRegistry>,
    ) -> Result<(), String> {
        let mut units = self.units.write().unwrap_or_else(PoisonError::into_inner);
        let mut entries = telemetry.map(|registry| {
            registry
                .units
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        });
        let mut breakers = BTreeSet::new();
        let mut limiters = BTreeSet::new();
        for registration in &pending {
            let (kind, unit, existing, duplicate) = match registration {
                PendingControlRegistration::CircuitBreaker { unit, .. } => (
                    "circuit breaker",
                    unit,
                    units.breakers.contains_key(unit)
                        || entries
                            .as_ref()
                            .is_some_and(|entries| entries.breakers.contains_key(unit)),
                    !breakers.insert(unit),
                ),
                PendingControlRegistration::RateLimiter { unit, .. } => (
                    "rate limiter",
                    unit,
                    units.limiters.contains_key(unit)
                        || entries
                            .as_ref()
                            .is_some_and(|entries| entries.limiters.contains_key(unit)),
                    !limiters.insert(unit),
                ),
            };
            if existing || duplicate {
                return Err(format!(
                    "a {kind} is already registered for {}",
                    describe_unit(unit)
                ));
            }
        }
        for registration in pending {
            match registration {
                PendingControlRegistration::CircuitBreaker { unit, policy } => {
                    if let Some(entries) = entries.as_mut() {
                        entries.breakers.insert(unit.clone(), policy.clone());
                    }
                    units.breakers.insert(unit, policy);
                }
                PendingControlRegistration::RateLimiter { unit, policy } => {
                    if let Some(entries) = entries.as_mut() {
                        entries.limiters.insert(unit.clone(), policy.clone());
                    }
                    units.limiters.insert(unit, policy);
                }
            }
        }
        Ok(())
    }
}

/// `ControlPolicyTelemetryRegistry` holds the breakers and limiters of one run. The metrics read
/// model samples each of them when `/metrics` is scraped.
#[derive(Default)]
pub struct ControlPolicyTelemetryRegistry {
    units: Mutex<PolicyUnits>,
}

impl ControlPolicyTelemetryRegistry {
    /// `ControlPolicyTelemetryRegistry::new` gives an empty registry for one run.
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn sample(&self) -> ControlPolicySamples {
        let (breakers, limiters) = {
            let units = self.units.lock().unwrap_or_else(PoisonError::into_inner);
            (
                units
                    .breakers
                    .iter()
                    .map(|(unit, policy)| (unit.clone(), policy.clone()))
                    .collect::<Vec<_>>(),
                units
                    .limiters
                    .iter()
                    .map(|(unit, policy)| (unit.clone(), policy.clone()))
                    .collect::<Vec<_>>(),
            )
        };
        ControlPolicySamples {
            breakers: breakers
                .into_iter()
                .map(|(unit, policy)| (unit, policy.sample()))
                .collect(),
            limiters: limiters
                .into_iter()
                .map(|(unit, policy)| (unit, policy.sample()))
                .collect(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ControlPolicySamples {
    pub(crate) breakers: Vec<(ControlUnit, Option<BreakerSample>)>,
    pub(crate) limiters: Vec<(ControlUnit, Option<LimiterSample>)>,
}
