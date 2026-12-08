// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::middleware::MiddlewareContext;
use async_trait::async_trait;
use obzenflow_core::event::observability::ObservationRecorder;
use obzenflow_core::event::{EffectFailureCode, EffectFailureSource, RetryDisposition};
use obzenflow_core::ChainEvent;
use obzenflow_runtime::effects::EffectError;
use std::sync::Arc;

/// Structured cause returned by a typed policy rejection so the effect
/// boundary can record it under the protected effect cursor.
#[derive(Debug, Clone)]
pub struct MiddlewareAbortCause {
    pub source: EffectFailureSource,
    pub code: EffectFailureCode,
    pub message: String,
    pub retry: RetryDisposition,
    pub event: Option<ChainEvent>,
}

/// Admission decision from one per-effect policy.
pub enum PolicyAdmission {
    /// Admit the invocation; the policy observes how the attempt ends.
    Admit,
    /// Reject execution outright, recorded as a `Failed` outcome under the
    /// effect cursor so strict replay reproduces the rejection.
    Reject(Box<MiddlewareAbortCause>),
}

/// How a guarded attempt ended, shown to every policy that admitted it.
pub enum EffectAttemptOutcome<'a> {
    /// The effect executed; on success the events are observation-grade
    /// derived copies of the authored facts.
    Executed(&'a Result<Vec<ChainEvent>, EffectError>),
    /// A later policy rejected execution; the protected call never went out.
    RejectedBy(&'a MiddlewareAbortCause),
}

/// A resilience policy guarding one declared effect (FLOWIP-120c).
#[async_trait]
pub trait EffectPolicy: Send + Sync {
    fn label(&self) -> &'static str;

    /// Admission for one effect invocation. May await; must not block the
    /// worker thread (the FLOWIP-114o boundary slice).
    async fn admit(&self, ctx: &mut MiddlewareContext) -> PolicyAdmission;

    /// Observation of how the attempt ended. Runs for every policy that
    /// admitted, regardless of which arm ended the attempt.
    fn observe(&self, attempt: &EffectAttemptOutcome<'_>, ctx: &mut MiddlewareContext);

    /// `EffectPolicy::install_observation_recorder` gives the policy the observation recorder
    /// of its stage. The policy offers the measurements of its unit to that recorder.
    fn install_observation_recorder(&self, _recorder: Arc<dyn ObservationRecorder>) {}
}

/// Event-aware effect policy for controls that genuinely need parent-event
/// access for admission or observation.
#[async_trait]
pub trait EventAwareEffectPolicy: Send + Sync {
    fn label(&self) -> &'static str;

    async fn admit(&self, event: &ChainEvent, ctx: &mut MiddlewareContext) -> PolicyAdmission;

    fn observe(
        &self,
        event: &ChainEvent,
        attempt: &EffectAttemptOutcome<'_>,
        ctx: &mut MiddlewareContext,
    );

    /// `EventAwareEffectPolicy::install_observation_recorder` gives the policy the
    /// observation recorder of its stage.
    fn install_observation_recorder(&self, _recorder: Arc<dyn ObservationRecorder>) {}
}
