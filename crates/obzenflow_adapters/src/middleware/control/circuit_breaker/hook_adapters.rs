// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::classifier::FailureClassification;
use super::state::CircuitBreakerStateView;
use super::state::CircuitState;
use super::{
    CircuitBreakerMiddleware, CircuitBreakerOpenEvidence, EffectAdmissionEpoch,
    EffectAdmissionFence,
};
use crate::middleware::context_keys::{
    CircuitBreakerIsProbe, CircuitBreakerProbeGeneration, CircuitBreakerProbeSlot,
    CircuitBreakerProbeSlotGuard,
};
use crate::middleware::MiddlewareContext;
use crate::middleware::{
    PolicyAdmission, SourceAdmission, SourcePolicy, SourcePolicyCtx, SourcePollOutcome,
};
use obzenflow_core::event::chain_event::ChainEvent;
use obzenflow_core::event::observability::ObservationRecorder;
use obzenflow_core::event::payloads::execution_payload::{
    CircuitBreakerRejectionReason, SourcePollErrorKind,
};
use obzenflow_runtime::effects::UnitActivityGuard;
use obzenflow_runtime::stages::source::strategies::{
    CompletionContext, CompletionDecision, CompletionGate,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// RAII guard for one source half-open probe slot.
pub(super) struct SourceProbeGuard {
    probe_in_flight: Arc<AtomicU32>,
    source_pending_probe: Arc<Mutex<Option<u64>>>,
    generation: u64,
    probe: Option<UnitActivityGuard>,
    released: bool,
}

impl SourceProbeGuard {
    pub(super) fn new(
        probe_in_flight: Arc<AtomicU32>,
        source_pending_probe: Arc<Mutex<Option<u64>>>,
        generation: u64,
    ) -> Self {
        Self {
            probe_in_flight,
            source_pending_probe,
            generation,
            probe: None,
            released: false,
        }
    }

    fn with_probe(mut self, probe: Option<UnitActivityGuard>) -> Self {
        self.probe = probe;
        self
    }
}

impl Drop for SourceProbeGuard {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        if let Ok(mut pending) = self.source_pending_probe.lock() {
            if pending.as_ref() == Some(&self.generation) {
                *pending = None;
            }
        }
        self.probe_in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

/// FLOWIP-115a: the source-boundary admission answer from
/// [`CircuitBreakerMiddleware::source_admit`].
pub(super) enum SourceAdmit {
    Continue {
        guard: Option<SourceProbeGuard>,
        event: Option<Box<ChainEvent>>,
    },
    Pause(Duration),
}

/// FLOWIP-115a: the source-path outcome handed to
/// [`CircuitBreakerMiddleware::source_settle`].
#[derive(Debug, Clone, Copy)]
pub(super) enum SourceOutcome {
    /// The poll produced output or reached a clean EOF.
    Success { poll_duration: Duration },
    /// The poll returned an error.
    Failure { poll_duration: Duration },
    /// The poll produced no data (drain, shutdown) before an outcome; the
    /// probe slot is released but breaker state is unchanged.
    Inconclusive,
    /// The breaker admitted the protected unit, but a later policy rejected
    /// before the protected call executed.
    NotExecuted,
}

/// FLOWIP-115a: source-boundary policy for the circuit breaker.
pub(super) struct CircuitBreakerSourcePolicy {
    pub(super) breaker: Arc<CircuitBreakerMiddleware>,
}

#[async_trait::async_trait]
impl SourcePolicy for CircuitBreakerSourcePolicy {
    fn label(&self) -> &'static str {
        "circuit_breaker"
    }

    fn install_observation_recorder(&self, recorder: Arc<dyn ObservationRecorder>) {
        self.breaker.install_observation_recorder(recorder);
    }

    async fn admit(&self, ctx: &mut SourcePolicyCtx) -> SourceAdmission {
        loop {
            match self.breaker.source_admit() {
                SourceAdmit::Continue { guard, event } => {
                    if let Some(event) = event {
                        ctx.write_control_event(*event);
                    }
                    let holds = ctx.middleware_context_mut().input_holds();
                    return SourceAdmission::Admit(guard.map(|guard| {
                        let probe = holds.and_then(|holds| {
                            holds.mark_probe(self.breaker.unit(), self.breaker.surface())
                        });
                        Box::new(guard.with_probe(probe))
                            as Box<dyn crate::middleware::SourceAdmissionGuard>
                    }));
                }
                SourceAdmit::Pause(delay) => {
                    match ctx.middleware_context_mut().input_holds().cloned() {
                        Some(holds) => {
                            holds
                                .wait_for_breaker(
                                    self.breaker.unit(),
                                    self.breaker.surface(),
                                    delay,
                                )
                                .await
                        }
                        None => tokio::time::sleep(delay).await,
                    }
                }
            }
        }
    }

    fn observe(&self, outcome: &SourcePollOutcome<'_>, ctx: &mut SourcePolicyCtx) {
        let source_outcome = match outcome {
            SourcePollOutcome::Delivered {
                batch,
                poll_duration,
            } if batch.has_error_marked => SourceOutcome::Failure {
                poll_duration: *poll_duration,
            },
            SourcePollOutcome::Delivered { poll_duration, .. }
            | SourcePollOutcome::Eof { poll_duration } => SourceOutcome::Success {
                poll_duration: *poll_duration,
            },
            // Classify through the category accessor so a terminal report keeps
            // its category's health meaning (084n B4).
            SourcePollOutcome::Failed { error, .. }
                if error.kind() == SourcePollErrorKind::Validation =>
            {
                SourceOutcome::Inconclusive
            }
            SourcePollOutcome::Failed { poll_duration, .. } => SourceOutcome::Failure {
                poll_duration: *poll_duration,
            },
            SourcePollOutcome::Empty { .. } => SourceOutcome::Inconclusive,
            SourcePollOutcome::RejectedBy { .. } => SourceOutcome::NotExecuted,
        };
        if let Some(event) = self.breaker.source_settle(source_outcome) {
            ctx.write_control_event(event);
        }
        self.breaker.observe_call(ctx.middleware_context_mut());
    }
}

/// FLOWIP-115b: source-completion companion for the circuit breaker.
#[derive(Debug)]
pub(crate) struct CircuitBreakerCompletionGate {
    view: Arc<dyn CircuitBreakerStateView>,
}

impl CircuitBreakerCompletionGate {
    pub(crate) fn new(view: Arc<dyn CircuitBreakerStateView>) -> Self {
        Self { view }
    }
}

impl CompletionGate for CircuitBreakerCompletionGate {
    fn on_natural_completion(&self, _ctx: &mut CompletionContext) -> CompletionDecision {
        if self.view.is_open() {
            CompletionDecision::PoisonEof
        } else {
            CompletionDecision::DefaultEof
        }
    }
}

enum EffectAdmissionDecision {
    Admit {
        transition_event: Option<ChainEvent>,
        probe: Option<(u64, CircuitBreakerProbeSlotGuard)>,
    },
    Reject {
        transition_event: Option<ChainEvent>,
        reason: CircuitBreakerRejectionReason,
    },
}

impl CircuitBreakerMiddleware {
    /// Authoritative effect admission used only by `EffectResilience`.
    ///
    /// The probe gate is always acquired before the recovery-state gate. That
    /// is the same order used by probe settlement, and the pair is held only
    /// for the in-memory epoch/state/probe decision. No limiter wait or
    /// physical I/O occurs in this critical section.
    pub(in crate::middleware::control) fn effect_admit(
        &self,
        ctx: &mut MiddlewareContext,
        fence: EffectAdmissionFence,
    ) -> PolicyAdmission {
        let decision = {
            let _probe_gate = self
                .probe_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let recovery_state_gate = self
                .effect_recovery_state_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let current_epoch =
                EffectAdmissionEpoch(self.effect_recovery_open_epoch.load(Ordering::SeqCst));

            if !fence.permits(current_epoch) {
                EffectAdmissionDecision::Reject {
                    transition_event: None,
                    reason: CircuitBreakerRejectionReason::CircuitOpen,
                }
            } else {
                let mut transition_event = None;
                let state = match self.current_state() {
                    CircuitState::Open if self.should_attempt_reset() => {
                        let (transitioned, event) = self.transition_to_inner_locked(
                            &recovery_state_gate,
                            CircuitState::HalfOpen,
                            None,
                        );
                        if transitioned {
                            self.probe_generation.fetch_add(1, Ordering::SeqCst);
                            self.success_count.store(0, Ordering::Relaxed);
                            transition_event = event;
                        }
                        self.current_state()
                    }
                    state => state,
                };

                match state {
                    CircuitState::Closed => EffectAdmissionDecision::Admit {
                        transition_event,
                        probe: None,
                    },
                    CircuitState::Open => EffectAdmissionDecision::Reject {
                        transition_event,
                        reason: CircuitBreakerRejectionReason::CircuitOpen,
                    },
                    CircuitState::HalfOpen => {
                        let probe_generation = self.probe_generation.load(Ordering::SeqCst);
                        let permitted = self.half_open_policy.permitted_probes.get();
                        let current = self.probe_in_flight.load(Ordering::SeqCst);
                        if current >= permitted {
                            EffectAdmissionDecision::Reject {
                                transition_event,
                                reason: CircuitBreakerRejectionReason::ProbeInProgress,
                            }
                        } else {
                            self.probe_in_flight.fetch_add(1, Ordering::SeqCst);
                            EffectAdmissionDecision::Admit {
                                transition_event,
                                probe: Some((
                                    probe_generation,
                                    CircuitBreakerProbeSlotGuard::new(
                                        self.probe_in_flight.clone(),
                                        self.changes.clone(),
                                    ),
                                )),
                            }
                        }
                    }
                }
            }
        };

        match decision {
            EffectAdmissionDecision::Admit {
                transition_event,
                probe,
            } => {
                if let Some(event) = transition_event {
                    ctx.write_control_event(event);
                }
                ctx.insert::<CircuitBreakerIsProbe>(probe.is_some());
                if let Some((generation, guard)) = probe {
                    let probe = ctx
                        .input_holds()
                        .and_then(|holds| holds.mark_probe(&self.unit, &self.surface));
                    ctx.insert::<CircuitBreakerProbeGeneration>(generation);
                    ctx.insert::<CircuitBreakerProbeSlot>(guard.with_probe(probe));
                }
                PolicyAdmission::Admit
            }
            EffectAdmissionDecision::Reject {
                transition_event,
                reason,
            } => {
                if let Some(event) = transition_event {
                    ctx.write_control_event(event);
                }
                PolicyAdmission::Reject(self.effect_rejection_cause(ctx, reason))
            }
        }
    }

    /// Read-only snapshot used before a limiter wait. It captures the current
    /// epoch but never transitions state or reserves a probe. An existing
    /// recovery session must present its original write-once epoch.
    pub(in crate::middleware::control) fn effect_precheck(
        &self,
        ctx: &mut MiddlewareContext,
        initial_epoch: Option<EffectAdmissionEpoch>,
    ) -> Result<EffectAdmissionEpoch, Box<crate::middleware::MiddlewareAbortCause>> {
        let observation = {
            let _state_gate = self
                .effect_recovery_state_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let epoch =
                EffectAdmissionEpoch(self.effect_recovery_open_epoch.load(Ordering::SeqCst));
            if initial_epoch.is_some_and(|initial| initial != epoch)
                || (matches!(self.current_state(), CircuitState::Open)
                    && !self.should_attempt_reset())
            {
                Err(CircuitBreakerRejectionReason::CircuitOpen)
            } else {
                Ok(epoch)
            }
        };

        observation.map_err(|reason| self.effect_rejection_cause(ctx, reason))
    }

    fn effect_rejection_cause(
        &self,
        ctx: &mut MiddlewareContext,
        reason: CircuitBreakerRejectionReason,
    ) -> Box<crate::middleware::MiddlewareAbortCause> {
        Box::new(self.record_rejection(ctx, reason))
    }

    /// Settle breaker health from an already final classification. Recovery
    /// uses this path so a custom health classifier is invoked exactly once
    /// per physical error and that value drives only health and evidence.
    pub(in crate::middleware::control) fn settle_classified_call(
        &self,
        classification: &FailureClassification,
        ctx: &mut MiddlewareContext,
    ) {
        let is_probe = ctx.get::<CircuitBreakerIsProbe>().copied().unwrap_or(false);

        // Track allowed calls (i.e. calls that reached the wrapped handler), regardless of
        // whether they succeeded. Rejections are tracked in `handle_open_like`.
        if let Ok(mut stats) = self.stats.lock() {
            stats.requests_processed += 1;
        }
        self.requests_total.fetch_add(1, Ordering::Relaxed);

        let is_success = matches!(classification, FailureClassification::Success);
        let counted_as_failure = self.counts_as_failure(classification);
        let contributes_health = is_success || counted_as_failure;
        if matches!(
            classification,
            FailureClassification::TransientFailure | FailureClassification::PermanentFailure
        ) {
            self.failures_total.fetch_add(1, Ordering::Relaxed);
        } else if is_success {
            self.successes_total.fetch_add(1, Ordering::Relaxed);
        }

        // FLOWIP-115f: the protected call's wall-clock duration is measured at the
        // effect boundary and threaded through the context, rather than read back
        // from a per-event `processing_time` field (which is now stamped at commit
        // time, after this observe pass).
        let call_duration: Option<Duration> = ctx
            .get::<crate::middleware::context_keys::EffectCallDurationNanos>()
            .copied()
            .map(Duration::from_nanos);
        if call_duration.is_some_and(|duration| self.is_slow_dependency_call(duration)) {
            self.slow_total.fetch_add(1, Ordering::Relaxed);
        }

        if is_probe {
            let probe_generation = ctx.get::<CircuitBreakerProbeGeneration>().copied();
            let _probe_gate = self
                .probe_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            drop(ctx.remove::<CircuitBreakerProbeSlot>());

            if contributes_health
                && probe_generation == Some(self.probe_generation.load(Ordering::SeqCst))
                && matches!(self.current_state(), CircuitState::HalfOpen)
            {
                if is_success {
                    self.success_count.fetch_add(1, Ordering::Relaxed);

                    // Probe succeeded — try to close the circuit. With
                    // permitted_probes > 1, another probe may have already
                    // moved the state; only the CAS winner runs side effects.
                    if self.transition_to(CircuitState::Closed, ctx) {
                        self.reset_health_after_successful_probe();

                        tracing::info!("Circuit breaker probe succeeded, circuit closed");
                    }
                } else {
                    // Probe failed — try to reopen the circuit. Only the
                    // CAS winner transitions; a late-arriving probe whose
                    // CAS fails is a no-op (another probe already decided).
                    if self.transition_to_open(
                        CircuitBreakerOpenEvidence::failed_half_open_probe(),
                        ctx,
                    ) {
                        tracing::warn!("Circuit breaker probe failed, circuit reopened");
                    }
                }
            }

            self.observe_call(ctx);
            return;
        }

        match self.current_state() {
            CircuitState::Closed => {
                if contributes_health {
                    if let Some(event) =
                        self.record_closed_outcome(counted_as_failure, call_duration)
                    {
                        ctx.write_control_event(event);
                    }
                }
            }

            CircuitState::HalfOpen => {
                // Non-probe calls cannot be admitted while HalfOpen.
            }

            CircuitState::Open => {
                // Nothing to do in post-handle for open state
            }
        }

        self.observe_call(ctx);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use obzenflow_core::event::{SourceDiagnostic, SourceDiagnosticReason};
    use obzenflow_core::{StageId, WriterId};
    use obzenflow_runtime::stages::SourceError;

    #[test]
    fn validation_source_failure_is_breaker_inconclusive() {
        let rejected = SourceDiagnostic::new(SourceDiagnosticReason::InvalidValue);
        // A terminal report keeps its category's health meaning.
        for error in [
            SourceError::Validation(rejected.clone()),
            SourceError::Terminal {
                kind: SourcePollErrorKind::Validation,
                diagnostic: rejected,
            },
        ] {
            let breaker = Arc::new(CircuitBreakerMiddleware::new(1));
            let policy = CircuitBreakerSourcePolicy {
                breaker: breaker.clone(),
            };
            let mut ctx = SourcePolicyCtx::new(WriterId::from(StageId::new()));

            policy.observe(
                &SourcePollOutcome::Failed {
                    error: &error,
                    poll_duration: Duration::from_secs(30),
                },
                &mut ctx,
            );

            assert_eq!(breaker.current_state(), CircuitState::Closed);
            assert_eq!(breaker.failure_count.load(Ordering::SeqCst), 0);
            assert_eq!(breaker.requests_total.load(Ordering::Relaxed), 0);
            assert_eq!(breaker.failures_total.load(Ordering::Relaxed), 0);
            assert_eq!(breaker.slow_total.load(Ordering::Relaxed), 0);
            assert!(ctx.take_control_events().is_empty());
        }
    }

    #[test]
    fn terminal_transport_failure_counts_as_dependency_failure() {
        let breaker = Arc::new(CircuitBreakerMiddleware::new(1));
        let policy = CircuitBreakerSourcePolicy {
            breaker: breaker.clone(),
        };
        let mut ctx = SourcePolicyCtx::new(WriterId::from(StageId::new()));
        let error = SourceError::Terminal {
            kind: SourcePollErrorKind::Transport,
            diagnostic: SourceDiagnosticReason::InputUnavailable.into(),
        };

        policy.observe(
            &SourcePollOutcome::Failed {
                error: &error,
                poll_duration: Duration::from_millis(5),
            },
            &mut ctx,
        );

        assert_eq!(breaker.failures_total.load(Ordering::Relaxed), 1);
    }

    #[cfg(feature = "test-support")]
    #[tokio::test(start_paused = true)]
    async fn source_open_breaker_marks_unit() {
        use crate::middleware::control::test_support::ticking_stage::{ticks, TickingStage};
        use obzenflow_core::event::observability::StageActivityKind;
        use obzenflow_core::metrics::{ControlSurface, UnitActivity};

        let policy = CircuitBreakerSourcePolicy {
            breaker: Arc::new(CircuitBreakerMiddleware::with_cooldown_for_stage(
                1,
                Duration::from_secs(5),
                StageId::new(),
                "stage".into(),
                ControlSurface::SourcePoll,
            )),
        };
        let stage = TickingStage::new();
        let mut ctx = SourcePolicyCtx::new(WriterId::from(StageId::new()));
        *ctx.middleware_context_mut() = MiddlewareContext::with_scope(
            obzenflow_core::MiddlewareExecutionScope::LiveSourceBoundary,
        )
        .with_input_holds(stage.holds.clone());
        policy.observe(
            &SourcePollOutcome::Failed {
                error: &SourceError::Transport(SourceDiagnosticReason::InputUnavailable.into()),
                poll_duration: Duration::from_millis(5),
            },
            &mut ctx,
        );
        let admitting = tokio::spawn(async move { policy.admit(&mut ctx).await });
        tokio::task::yield_now().await;

        ticks(2).await;
        assert_eq!(stage.reading(UnitActivity::WaitingForBreaker), Some(true));
        assert!(stage.seconds(StageActivityKind::WaitingToRetry) > 0.0);

        ticks(4).await;
        let admission = admitting.await.expect("the breaker admits a probe");
        ticks(1).await;
        assert_eq!(stage.reading(UnitActivity::WaitingForBreaker), Some(false));
        assert_eq!(stage.reading(UnitActivity::ProbeInProgress), Some(true));

        drop(admission);
        ticks(1).await;
        assert_eq!(stage.reading(UnitActivity::ProbeInProgress), Some(false));
    }
}
