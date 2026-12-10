// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! The `policies` module defines [`ControlPolicies`], which keeps the policy instance of each
//! composite unit of a flow.

use super::circuit_breaker::CircuitBreakerMiddleware;
use super::rate_limiter::RateLimiterMiddleware;
use crate::middleware::ProtectedUnitOwner;
use obzenflow_core::id::StageId;
use obzenflow_core::metrics::{ControlSurface, ControlUnit, ControlUnitOwner};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

pub(crate) enum PendingControlRegistration {
    CircuitBreaker {
        stage_id: StageId,
        surface: ControlSurface,
        policy: Arc<CircuitBreakerMiddleware>,
    },
    RateLimiter {
        stage_id: StageId,
        surface: ControlSurface,
        policy: Arc<RateLimiterMiddleware>,
    },
}

impl PendingControlRegistration {
    pub(crate) fn target(&self) -> (StageId, &ControlSurface) {
        match self {
            Self::CircuitBreaker {
                stage_id, surface, ..
            }
            | Self::RateLimiter {
                stage_id, surface, ..
            } => (*stage_id, surface),
        }
    }

    fn family(&self) -> ControlFamily {
        match self {
            Self::CircuitBreaker { .. } => ControlFamily::CircuitBreaker,
            Self::RateLimiter { .. } => ControlFamily::RateLimiter,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ControlFamily {
    CircuitBreaker,
    RateLimiter,
}

impl ControlFamily {
    fn label(self) -> &'static str {
        match self {
            Self::CircuitBreaker => "circuit breaker",
            Self::RateLimiter => "rate limiter",
        }
    }
}

/// `ControlPolicies` keeps the policy instance of each composite unit of one flow. It
/// refuses a second policy of one family for one stage and surface.
#[derive(Default)]
pub struct ControlPolicies {
    registered: Mutex<HashSet<(StageId, ControlFamily, ControlSurface)>>,
    breakers: RwLock<HashMap<ControlUnit, Arc<CircuitBreakerMiddleware>>>,
    limiters: RwLock<HashMap<ControlUnit, Arc<RateLimiterMiddleware>>>,
}

impl ControlPolicies {
    pub fn new() -> Self {
        Self::default()
    }

    /// `ControlPolicies::has_breaker` returns `true` when the stage `stage_id` has a
    /// registered circuit breaker.
    pub fn has_breaker(&self, stage_id: StageId) -> bool {
        self.has_family(stage_id, ControlFamily::CircuitBreaker)
    }

    /// `ControlPolicies::has_limiter` returns `true` when the stage `stage_id` has a
    /// registered rate limiter.
    pub fn has_limiter(&self, stage_id: StageId) -> bool {
        self.has_family(stage_id, ControlFamily::RateLimiter)
    }

    fn has_family(&self, stage_id: StageId, family: ControlFamily) -> bool {
        self.registered
            .lock()
            .expect("the registrations lock of ControlPolicies is poisoned")
            .iter()
            .any(|(registered, registered_family, _)| {
                *registered == stage_id && *registered_family == family
            })
    }

    pub(crate) fn breaker(&self, unit: &ControlUnit) -> Option<Arc<CircuitBreakerMiddleware>> {
        self.breakers
            .read()
            .expect("the breakers lock of ControlPolicies is poisoned")
            .get(unit)
            .cloned()
    }

    pub(crate) fn limiter(&self, unit: &ControlUnit) -> Option<Arc<RateLimiterMiddleware>> {
        self.limiters
            .read()
            .expect("the limiters lock of ControlPolicies is poisoned")
            .get(unit)
            .cloned()
    }

    pub(crate) fn commit_batch(
        &self,
        pending: Vec<PendingControlRegistration>,
        owner: &ProtectedUnitOwner,
    ) -> Result<(), String> {
        let mut registered = self
            .registered
            .lock()
            .expect("the registrations lock of ControlPolicies is poisoned");
        let mut batch = HashSet::new();
        for registration in &pending {
            let (stage_id, surface) = registration.target();
            let key = (stage_id, registration.family(), surface.clone());
            if registered.contains(&key) || !batch.insert(key) {
                return Err(format!(
                    "stage {stage_id} already has a {} on the surface {} with the effect type {:?}",
                    registration.family().label(),
                    surface.label(),
                    surface.effect_type_label(),
                ));
            }
        }
        registered.extend(batch);
        let ProtectedUnitOwner::Composite(composite) = owner else {
            return Ok(());
        };
        for registration in pending {
            match registration {
                PendingControlRegistration::CircuitBreaker {
                    surface, policy, ..
                } => {
                    self.breakers
                        .write()
                        .expect("the breakers lock of ControlPolicies is poisoned")
                        .insert(
                            ControlUnit::new(
                                ControlUnitOwner::Composite(composite.clone()),
                                surface,
                            ),
                            policy,
                        );
                }
                PendingControlRegistration::RateLimiter {
                    surface, policy, ..
                } => {
                    self.limiters
                        .write()
                        .expect("the limiters lock of ControlPolicies is poisoned")
                        .insert(
                            ControlUnit::new(
                                ControlUnitOwner::Composite(composite.clone()),
                                surface,
                            ),
                            policy,
                        );
                }
            }
        }
        Ok(())
    }
}
