// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Circuit breaker middleware for fail-fast behavior
//!
//! This middleware implements the circuit breaker pattern to prevent
//! cascading failures. It emits raw events that can be consumed by
//! monitoring and SLI middleware.

use crate::middleware::{
    context_keys::{CircuitBreakerIsProbe, CircuitBreakerProbeSlot, CircuitBreakerRetryAfterMs},
    MiddlewareAbortCause, MiddlewareContext,
};
use obzenflow_core::event::chain_event::ChainEvent;
use obzenflow_core::event::observability::ObservationRecord;
use obzenflow_core::event::payloads::execution_payload::{
    CircuitBreakerFact, CircuitBreakerOpenTrigger, CircuitBreakerRejectionReason,
    CircuitState as RecordedCircuitState, ControlSurface, ExecutionPayload,
};
use obzenflow_core::event::status::processing_status::{ErrorKind, ProcessingStatus};
use obzenflow_core::event::{
    ChainEventFactory, CircuitBreakerOpenedEventParams, EffectFailureCode, EffectFailureSource,
    RetryDisposition,
};
use obzenflow_core::{StageId, StageKey, WriterId};
use obzenflow_runtime::effects::EffectError;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

mod classifier;
mod config;
mod factory;
mod hook_adapters;
mod retry;
mod state;
mod window;

pub(crate) use classifier::effect_error_event;
pub(in crate::middleware::control) use classifier::FailureClassification;
pub use classifier::FailureHealth;
pub use config::CircuitBreakerConfigError;
use config::HalfOpenPolicy;
pub(in crate::middleware::control) use config::{OpenForCurve, OpenForMode};
pub(in crate::middleware::control) use factory::CircuitBreakerFactory;
pub(in crate::middleware::control) use factory::ValidatedCircuitBreaker;
pub use factory::{circuit_breaker, CircuitBreaker};
pub(in crate::middleware::control) use retry::DEFAULT_MAX_OUTAGE_WAIT;
pub use retry::{retry, OnRefusal, Retry};

use classifier::FailureClassificationClassifier;
pub(in crate::middleware::control) use config::CircuitBreakerFailureMode;
use hook_adapters::{SourceAdmit, SourceOutcome, SourceProbeGuard};
pub(crate) use state::CircuitBreakerStateView;
use state::CircuitState;
pub(in crate::middleware::control) use window::FailureWindow;
use window::{CallSample, FailureWindowState};

const CIRCUIT_BREAKER_ABORT_SOURCE: &str = "circuit_breaker";

/// Immutable evidence captured at the decision point and carried to the CAS
/// winner that authors the durable Opened row.
#[derive(Debug, Clone, Copy)]
struct CircuitBreakerOpenEvidence {
    trigger: CircuitBreakerOpenTrigger,
    observed_calls: u64,
    error_rate: f64,
    failure_count: u64,
    slow_call_rate: Option<f64>,
    slow_call_count: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct RateWindowOpeningSnapshot {
    observed_calls: usize,
    failure_count: usize,
    error_rate: f64,
    slow_call_count: usize,
    slow_call_rate: f64,
    open_on_failures: bool,
    open_on_slow_calls: bool,
    slow_call_trigger_configured: bool,
}

impl CircuitBreakerOpenEvidence {
    fn consecutive_failures(failure_count: usize) -> Self {
        Self {
            trigger: CircuitBreakerOpenTrigger::ConsecutiveFailures,
            observed_calls: failure_count as u64,
            error_rate: 1.0,
            failure_count: failure_count as u64,
            slow_call_rate: None,
            slow_call_count: None,
        }
    }

    fn rate_window(snapshot: RateWindowOpeningSnapshot) -> Self {
        let RateWindowOpeningSnapshot {
            observed_calls,
            failure_count,
            error_rate,
            slow_call_count,
            slow_call_rate,
            open_on_failures,
            open_on_slow_calls,
            slow_call_trigger_configured,
        } = snapshot;
        let trigger = match (open_on_failures, open_on_slow_calls) {
            (true, true) => CircuitBreakerOpenTrigger::FailureAndSlowCallRate,
            (true, false) => CircuitBreakerOpenTrigger::FailureRate,
            (false, true) => CircuitBreakerOpenTrigger::SlowCallRate,
            (false, false) => unreachable!("rate-window evidence requires an opening trigger"),
        };
        Self {
            trigger,
            observed_calls: observed_calls as u64,
            error_rate,
            failure_count: failure_count as u64,
            slow_call_rate: slow_call_trigger_configured.then_some(slow_call_rate),
            slow_call_count: slow_call_trigger_configured.then_some(slow_call_count as u64),
        }
    }

    fn failed_half_open_probe() -> Self {
        Self {
            trigger: CircuitBreakerOpenTrigger::HalfOpenProbeFailure,
            observed_calls: 1,
            error_rate: 1.0,
            failure_count: 1,
            slow_call_rate: None,
            slow_call_count: None,
        }
    }

    fn into_event_params(
        self,
        unit: StageKey,
        surface: ControlSurface,
        cooldown: Duration,
    ) -> CircuitBreakerOpenedEventParams {
        CircuitBreakerOpenedEventParams {
            unit,
            surface,
            cooldown_ms: cooldown.as_millis().min(u64::MAX as u128) as u64,
            trigger: self.trigger,
            observed_calls: self.observed_calls,
            error_rate: self.error_rate,
            failure_count: self.failure_count,
            slow_call_rate: self.slow_call_rate,
            slow_call_count: self.slow_call_count,
            last_error: None,
        }
    }
}

/// Write-once circuit epoch captured by an effect recovery session.
///
/// This token deliberately lives outside `MiddlewareContext`: the recovery
/// controller owns it and no later admission pass can overwrite it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::middleware::control) struct EffectAdmissionEpoch(u64);

/// The two observations that must still name the current breaker epoch at the
/// final, linearised admission point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::middleware::control) struct EffectAdmissionFence {
    initial: EffectAdmissionEpoch,
    reservation: EffectAdmissionEpoch,
}

impl EffectAdmissionFence {
    pub(in crate::middleware::control) fn new(
        initial: EffectAdmissionEpoch,
        reservation: EffectAdmissionEpoch,
    ) -> Self {
        Self {
            initial,
            reservation,
        }
    }

    fn permits(self, current: EffectAdmissionEpoch) -> bool {
        self.initial == current && self.reservation == current
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::middleware::control) enum OutageAdmission {
    Closed,
    ReopensAt(Instant),
    ProbeBusy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::middleware::control) struct EffectOutage {
    pub(in crate::middleware::control) admission: OutageAdmission,
    pub(in crate::middleware::control) started_at: Option<Instant>,
}

#[derive(Debug, Clone, Copy)]
enum CircuitBreakerAbortCode {
    CircuitOpen,
    ProbeInProgress,
    Rejected,
}

impl CircuitBreakerAbortCode {
    fn from_rejection_reason(reason: CircuitBreakerRejectionReason) -> Self {
        match reason {
            CircuitBreakerRejectionReason::CircuitOpen => Self::CircuitOpen,
            CircuitBreakerRejectionReason::ProbeInProgress => Self::ProbeInProgress,
            CircuitBreakerRejectionReason::Unknown => Self::Rejected,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::CircuitOpen => "circuit_open",
            Self::ProbeInProgress => "probe_in_progress",
            Self::Rejected => "rejected",
        }
    }

    fn effect_code(self) -> EffectFailureCode {
        EffectFailureCode::new(self.as_str())
    }

    fn message(self) -> String {
        format!(
            "circuit breaker rejected effect execution: {}",
            self.as_str()
        )
    }
}

pub struct CircuitBreakerFamily;

/// Circuit breaker middleware that prevents cascading failures.
///
/// Stage-level breaker and limiter instances remain independent controls. At
/// the effect boundary, the internal coordinated execution plan
/// instead owns an affine limiter reservation and commits it only immediately
/// before an admitted physical call, so an open-circuit rejection consumes no
/// permit.
pub(crate) struct CircuitBreakerMiddleware {
    /// Current state of the circuit breaker
    state: Arc<AtomicU8>,
    /// Number of consecutive successes
    success_count: Arc<AtomicUsize>,
    /// Number of consecutive failures
    failure_count: Arc<AtomicUsize>,
    /// Failure mode for deciding when to open while Closed.
    failure_mode: CircuitBreakerFailureMode,
    /// Sliding window state for rate-based failure detection (when enabled).
    rate_window: Option<Arc<Mutex<FailureWindowState>>>,
    /// Duration of the first opening of an outage
    cooldown: Duration,
    open_for_curve: OpenForCurve,
    open_period: Arc<Mutex<Duration>>,
    /// When the circuit was opened
    opened_at: Arc<Mutex<Option<Instant>>>,
    outage_started_at: Arc<Mutex<Option<Instant>>>,
    changes: Arc<tokio::sync::Notify>,
    /// Number of probe requests in flight (for half-open state)
    probe_in_flight: Arc<AtomicU32>,
    /// Serialises half-open epoch changes with probe admission.
    probe_gate: Arc<Mutex<()>>,
    /// Monotonic epoch for half-open probe outcomes.
    probe_generation: Arc<AtomicU64>,
    effect_recovery_state_gate: Arc<Mutex<()>>,
    /// Monotonic count of successful transitions into Open. Recovery sessions
    /// capture the value at initial admission and reject any later physical
    /// continuation after it changes, even if the circuit is Closed again.
    effect_recovery_open_epoch: Arc<AtomicU64>,
    /// FLOWIP-115a: the probe generation reserved by the source boundary policy,
    /// read by observation to classify the probe. The RAII guard releases the
    /// slot and clears this marker on cancellation.
    source_pending_probe: Arc<Mutex<Option<u64>>>,
    /// Statistics for periodic summaries
    stats: Arc<Mutex<CircuitBreakerStats>>,
    clock: Arc<Mutex<BreakerClock>>,
    _handle: Option<BreakerHandle>,
    requests_total: Arc<AtomicU64>,
    successes_total: Arc<AtomicU64>,
    failures_total: Arc<AtomicU64>,
    slow_total: Arc<AtomicU64>,
    rejections_total: Arc<AtomicU64>,
    opened_total: Arc<AtomicU64>,
    /// Writer identity used for durable observability/control events.
    ///
    /// This must match the stage's writer_id so vector-clock watermarks and
    /// stage attribution remain correct in downstream consumers.
    writer_id: WriterId,
    unit: StageKey,
    surface: ControlSurface,
    /// Optional typed failure-only health override.
    failure_classification_classifier: Option<FailureClassificationClassifier>,
    /// Policy controlling behaviour while the circuit is HalfOpen.
    half_open_policy: HalfOpenPolicy,
    rate_limited_counts_as_failure: bool,
    #[cfg(test)]
    transition_gate: Arc<Mutex<Option<Arc<std::sync::Barrier>>>>,
}

#[derive(Debug)]
struct BreakerClock {
    state: CircuitState,
    changed_at: Instant,
    time_in: [Duration; 3],
    handles: usize,
    stopped_at: Option<Instant>,
}

impl BreakerClock {
    fn new(now: Instant) -> Self {
        Self {
            state: CircuitState::Closed,
            changed_at: now,
            time_in: [Duration::ZERO; 3],
            handles: 0,
            stopped_at: None,
        }
    }

    fn end(&self, now: Instant) -> Instant {
        self.stopped_at.map_or(now, |stopped| stopped.min(now))
    }

    fn change(&mut self, to: CircuitState, now: Instant) -> Duration {
        let end = self.end(now);
        let elapsed = end.saturating_duration_since(self.changed_at);
        self.time_in[self.state as usize] += elapsed;
        self.state = to;
        self.changed_at = end;
        elapsed
    }

    fn times(&self, now: Instant) -> [Duration; 3] {
        let mut times = self.time_in;
        times[self.state as usize] += self.end(now).saturating_duration_since(self.changed_at);
        times
    }
}

#[derive(Debug)]
struct BreakerHandle {
    clock: Arc<Mutex<BreakerClock>>,
}

impl BreakerHandle {
    fn new(clock: Arc<Mutex<BreakerClock>>) -> Self {
        {
            let mut record = clock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(stopped) = record.stopped_at.take() {
                let state = record.state;
                let elapsed = stopped.saturating_duration_since(record.changed_at);
                record.time_in[state as usize] += elapsed;
                record.changed_at = Instant::now();
            }
            record.handles += 1;
        }
        Self { clock }
    }
}

impl Drop for BreakerHandle {
    fn drop(&mut self) {
        let mut record = self
            .clock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        record.handles = record.handles.saturating_sub(1);
        if record.handles == 0 && record.stopped_at.is_none() {
            record.stopped_at = Some(Instant::now());
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct BreakerSample {
    pub(crate) state: RecordedCircuitState,
    pub(crate) requests_total: u64,
    pub(crate) successes_total: u64,
    pub(crate) failures_total: u64,
    pub(crate) slow_total: u64,
    pub(crate) rejections_total: u64,
    pub(crate) opened_total: u64,
    pub(crate) consecutive_failures: u64,
    pub(crate) rejection_rate: f64,
    pub(crate) time_in_closed_seconds: f64,
    pub(crate) time_in_open_seconds: f64,
    pub(crate) time_in_half_open_seconds: f64,
}

#[derive(Debug)]
struct CircuitBreakerStats {
    requests_processed: u64,
    requests_rejected: u64,
    last_summary: Instant,
}

impl Default for CircuitBreakerStats {
    fn default() -> Self {
        Self {
            requests_processed: 0,
            requests_rejected: 0,
            last_summary: Instant::now(),
        }
    }
}

impl CircuitBreakerMiddleware {
    /// Create a new circuit breaker with the given failure threshold
    #[cfg(test)]
    pub(crate) fn new(threshold: usize) -> Self {
        Self::construct(
            threshold,
            Duration::from_secs(60),
            None,
            StageKey::from("breaker"),
            ControlSurface::SourcePoll,
        )
    }

    pub(in crate::middleware::control) fn with_cooldown_for_stage(
        threshold: usize,
        cooldown: Duration,
        stage_id: StageId,
        unit: StageKey,
        surface: ControlSurface,
    ) -> Self {
        Self::construct(threshold, cooldown, Some(stage_id), unit, surface)
    }

    pub(in crate::middleware::control) fn handle_for(&self, stage_id: StageId) -> Self {
        Self {
            state: self.state.clone(),
            success_count: self.success_count.clone(),
            failure_count: self.failure_count.clone(),
            failure_mode: self.failure_mode.clone(),
            rate_window: self.rate_window.clone(),
            cooldown: self.cooldown,
            open_for_curve: self.open_for_curve,
            open_period: self.open_period.clone(),
            opened_at: self.opened_at.clone(),
            outage_started_at: self.outage_started_at.clone(),
            changes: self.changes.clone(),
            probe_in_flight: self.probe_in_flight.clone(),
            probe_gate: self.probe_gate.clone(),
            probe_generation: self.probe_generation.clone(),
            effect_recovery_state_gate: self.effect_recovery_state_gate.clone(),
            effect_recovery_open_epoch: self.effect_recovery_open_epoch.clone(),
            source_pending_probe: self.source_pending_probe.clone(),
            stats: self.stats.clone(),
            clock: self.clock.clone(),
            _handle: Some(BreakerHandle::new(self.clock.clone())),
            requests_total: self.requests_total.clone(),
            successes_total: self.successes_total.clone(),
            failures_total: self.failures_total.clone(),
            slow_total: self.slow_total.clone(),
            rejections_total: self.rejections_total.clone(),
            opened_total: self.opened_total.clone(),
            writer_id: WriterId::from(stage_id),
            unit: self.unit.clone(),
            surface: self.surface.clone(),
            failure_classification_classifier: self.failure_classification_classifier.clone(),
            half_open_policy: self.half_open_policy.clone(),
            rate_limited_counts_as_failure: self.rate_limited_counts_as_failure,
            #[cfg(test)]
            transition_gate: self.transition_gate.clone(),
        }
    }

    fn construct(
        threshold: usize,
        cooldown: Duration,
        stage_id: Option<StageId>,
        unit: StageKey,
        surface: ControlSurface,
    ) -> Self {
        debug_assert!(
            threshold > 0 && threshold <= u32::MAX as usize,
            "CircuitBreaker threshold must be in 1..=u32::MAX"
        );
        let max_failures = NonZeroU32::new(threshold as u32)
            .expect("CircuitBreaker threshold must be greater than zero");
        let failure_mode = CircuitBreakerFailureMode::Consecutive { max_failures };
        Self {
            state: Arc::new(AtomicU8::new(CircuitState::Closed as u8)),
            success_count: Arc::new(AtomicUsize::new(0)),
            failure_count: Arc::new(AtomicUsize::new(0)),
            failure_mode,
            rate_window: None,
            cooldown,
            open_for_curve: OpenForCurve::Fixed,
            open_period: Arc::new(Mutex::new(cooldown)),
            opened_at: Arc::new(Mutex::new(None)),
            outage_started_at: Arc::new(Mutex::new(None)),
            changes: Arc::new(tokio::sync::Notify::new()),
            probe_in_flight: Arc::new(AtomicU32::new(0)),
            probe_gate: Arc::new(Mutex::new(())),
            probe_generation: Arc::new(AtomicU64::new(0)),
            effect_recovery_state_gate: Arc::new(Mutex::new(())),
            effect_recovery_open_epoch: Arc::new(AtomicU64::new(0)),
            source_pending_probe: Arc::new(Mutex::new(None)),
            stats: Arc::new(Mutex::new(CircuitBreakerStats {
                requests_processed: 0,
                requests_rejected: 0,
                last_summary: Instant::now(),
            })),
            clock: Arc::new(Mutex::new(BreakerClock::new(Instant::now()))),
            _handle: None,
            requests_total: Arc::new(AtomicU64::new(0)),
            successes_total: Arc::new(AtomicU64::new(0)),
            failures_total: Arc::new(AtomicU64::new(0)),
            slow_total: Arc::new(AtomicU64::new(0)),
            rejections_total: Arc::new(AtomicU64::new(0)),
            opened_total: Arc::new(AtomicU64::new(0)),
            writer_id: stage_id
                .map(WriterId::from)
                .unwrap_or_else(|| WriterId::from(StageId::new())),
            unit,
            surface,
            failure_classification_classifier: None,
            half_open_policy: HalfOpenPolicy::default(),
            rate_limited_counts_as_failure: false,
            #[cfg(test)]
            transition_gate: Arc::new(Mutex::new(None)),
        }
    }

    #[cfg(test)]
    fn pause_mid_transition(&self) {
        let gate = self
            .transition_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(gate) = gate {
            gate.wait();
            gate.wait();
        }
    }

    pub(in crate::middleware::control) fn unit(&self) -> &StageKey {
        &self.unit
    }

    pub(in crate::middleware::control) fn surface(&self) -> &ControlSurface {
        &self.surface
    }

    pub(crate) fn state_view(&self) -> CircuitBreakerStateView {
        CircuitBreakerStateView {
            state: self.state.clone(),
        }
    }

    pub(crate) fn sample(&self) -> Option<BreakerSample> {
        let clock = self.clock.try_lock().ok()?;
        let times = clock.times(Instant::now());
        let state = clock.state;
        drop(clock);
        let rejection_rate = {
            let stats = self.stats.try_lock().ok()?;
            let observed = stats.requests_processed + stats.requests_rejected;
            if observed > 0 {
                stats.requests_rejected as f64 / observed as f64
            } else {
                0.0
            }
        };
        Some(BreakerSample {
            state: state.into(),
            requests_total: self.requests_total.load(Ordering::Relaxed),
            successes_total: self.successes_total.load(Ordering::Relaxed),
            failures_total: self.failures_total.load(Ordering::Relaxed),
            slow_total: self.slow_total.load(Ordering::Relaxed),
            rejections_total: self.rejections_total.load(Ordering::Relaxed),
            opened_total: self.opened_total.load(Ordering::Relaxed),
            consecutive_failures: self.failure_count.load(Ordering::SeqCst) as u64,
            rejection_rate,
            time_in_closed_seconds: times[CircuitState::Closed as usize].as_secs_f64(),
            time_in_open_seconds: times[CircuitState::Open as usize].as_secs_f64(),
            time_in_half_open_seconds: times[CircuitState::HalfOpen as usize].as_secs_f64(),
        })
    }

    pub(in crate::middleware::control) fn needs_probe(&self) -> bool {
        self.current_state() != CircuitState::Closed
    }

    fn current_state(&self) -> CircuitState {
        CircuitState::from(self.state.load(Ordering::SeqCst))
    }

    pub(in crate::middleware::control) fn effect_recovery_epoch_is_current(
        &self,
        admitted_epoch: EffectAdmissionEpoch,
    ) -> bool {
        let _state_gate = self
            .effect_recovery_state_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        matches!(self.current_state(), CircuitState::Closed)
            && EffectAdmissionEpoch(self.effect_recovery_open_epoch.load(Ordering::SeqCst))
                == admitted_epoch
    }

    pub(in crate::middleware::control) fn effect_probe_left_half_open(
        &self,
        admitted_epoch: EffectAdmissionEpoch,
    ) -> bool {
        let _state_gate = self
            .effect_recovery_state_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        matches!(self.current_state(), CircuitState::HalfOpen)
            && EffectAdmissionEpoch(self.effect_recovery_open_epoch.load(Ordering::SeqCst))
                == admitted_epoch
    }

    pub(in crate::middleware::control) fn is_effect_probe(&self, ctx: &MiddlewareContext) -> bool {
        ctx.get::<CircuitBreakerIsProbe>().copied().unwrap_or(false)
    }

    fn reset_health_after_successful_probe(&self) {
        self.failure_count.store(0, Ordering::SeqCst);
        if let Some(rate_window) = &self.rate_window {
            rate_window
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clear();
        }
    }

    fn record_closed_outcome(
        &self,
        counted_as_failure: bool,
        call_duration: Option<Duration>,
    ) -> Option<ChainEvent> {
        let consecutive_failures = if counted_as_failure {
            self.failure_count.fetch_add(1, Ordering::SeqCst) + 1
        } else {
            self.failure_count.store(0, Ordering::SeqCst);
            0
        };

        match &self.failure_mode {
            CircuitBreakerFailureMode::Consecutive { max_failures } => {
                if counted_as_failure && (consecutive_failures as u32) >= max_failures.get() {
                    let evidence =
                        CircuitBreakerOpenEvidence::consecutive_failures(consecutive_failures);
                    let event = self.transition_to_open_inner(evidence).1;
                    if event.is_some() {
                        tracing::warn!(
                            "Circuit breaker opened after {} consecutive failures",
                            consecutive_failures
                        );
                    }
                    return event;
                }
            }
            CircuitBreakerFailureMode::RateBased {
                window,
                failure_rate_threshold,
                slow_call_rate_threshold,
                slow_call_duration_threshold,
                minimum_calls,
            } => {
                let is_slow = match (slow_call_duration_threshold, call_duration) {
                    (Some(threshold), Some(duration)) => duration >= *threshold,
                    _ => false,
                };

                if let Some(state_mutex) = &self.rate_window {
                    if let Ok(mut state) = state_mutex.lock() {
                        let capacity = state.capacity();
                        if capacity > 0 {
                            state.push(CallSample {
                                is_failure: counted_as_failure,
                                is_slow,
                            });
                        }

                        let mut observed = 0usize;
                        let mut failures = 0usize;
                        let mut slow_calls = 0usize;

                        let FailureWindow::Count { size } = window;
                        let max = (*size as usize).min(state.capacity());
                        for sample in state.iter().take(max) {
                            observed += 1;
                            if sample.is_failure {
                                failures += 1;
                            }
                            if sample.is_slow {
                                slow_calls += 1;
                            }
                        }

                        if (observed as u32) >= minimum_calls.get() {
                            // The count window is bounded by `u32`, so every
                            // integer in these ratios is represented exactly as
                            // `f64`. `minimum_calls` is non-zero, making the
                            // denominator positive here.
                            let denom = observed as f64;
                            let failure_rate = failures as f64 / denom;
                            let slow_rate = slow_calls as f64 / denom;

                            let open_on_failures = failure_rate_threshold
                                .as_ref()
                                .is_some_and(|threshold| failure_rate >= threshold.get());
                            let open_on_slow = slow_call_rate_threshold
                                .as_ref()
                                .is_some_and(|threshold| slow_rate >= threshold.get());

                            if open_on_failures || open_on_slow {
                                let evidence = CircuitBreakerOpenEvidence::rate_window(
                                    RateWindowOpeningSnapshot {
                                        observed_calls: observed,
                                        failure_count: failures,
                                        error_rate: failure_rate,
                                        slow_call_count: slow_calls,
                                        slow_call_rate: slow_rate,
                                        open_on_failures,
                                        open_on_slow_calls: open_on_slow,
                                        slow_call_trigger_configured: slow_call_rate_threshold
                                            .is_some(),
                                    },
                                );
                                let event = self.transition_to_open_inner(evidence).1;
                                if event.is_some() {
                                    tracing::warn!(
                                        "Circuit breaker opened (rate-based) after {} calls (failures: {})",
                                        observed,
                                        failures
                                    );
                                }
                                return event;
                            }
                        }
                    }
                }
            }
        }

        None
    }

    fn counts_as_failure(&self, classification: &FailureClassification) -> bool {
        match classification {
            FailureClassification::Success => false,
            FailureClassification::TransientFailure => true,
            FailureClassification::PermanentFailure => true,
            FailureClassification::RateLimited(_) => self.rate_limited_counts_as_failure,
            FailureClassification::Ignored => false,
        }
    }

    pub(in crate::middleware::control) fn classify_call(
        &self,
        outputs: &[ChainEvent],
        ctx: &MiddlewareContext,
    ) -> (FailureClassification, Option<ErrorKind>, Option<String>) {
        let retry_after_ms = ctx.get::<CircuitBreakerRetryAfterMs>().copied();
        let retry_after = retry_after_ms.map(Duration::from_millis);

        let mut saw_transient = false;
        let mut saw_rate_limited: Option<Duration> = None;
        let mut saw_permanent = false;

        let mut first_error_kind: Option<ErrorKind> = None;
        let mut first_error_message: Option<String> = None;

        for out in outputs {
            if let ProcessingStatus::Error { kind, message } = &out.processing.status {
                if first_error_kind.is_none() {
                    first_error_kind = kind.clone();
                    first_error_message = Some(message.clone());
                }

                match kind {
                    Some(ErrorKind::Timeout) | Some(ErrorKind::Remote) => {
                        saw_transient = true;
                    }
                    Some(ErrorKind::Deserialization) => {
                        // Deserialization errors are deterministic — the same
                        // payload will produce the same error on every retry
                        // (poison pill). Count toward breaker opening, do not
                        // retry.
                        saw_permanent = true;
                    }
                    Some(ErrorKind::RateLimited) => {
                        let delay = retry_after.unwrap_or(Duration::from_millis(0));
                        saw_rate_limited = Some(
                            saw_rate_limited
                                .map(|existing| existing.max(delay))
                                .unwrap_or(delay),
                        );
                    }
                    Some(ErrorKind::PermanentFailure) => {
                        saw_permanent = true;
                    }
                    Some(ErrorKind::Validation) | Some(ErrorKind::Domain) => {
                        // Caller/domain failures are ignored for breaker health.
                    }
                    None | Some(ErrorKind::Unknown) => saw_transient = true,
                }
            }
        }

        let base_classification = if saw_permanent {
            FailureClassification::PermanentFailure
        } else if let Some(delay) = saw_rate_limited {
            FailureClassification::RateLimited(delay)
        } else if saw_transient {
            FailureClassification::TransientFailure
        } else if first_error_kind.is_some() {
            // Validation and domain outcomes are real dependency results, but
            // neither success nor dependency-health failure.
            FailureClassification::Ignored
        } else {
            FailureClassification::Success
        };

        (base_classification, first_error_kind, first_error_message)
    }

    pub(in crate::middleware::control) fn classify_effect_error(
        &self,
        event: &ChainEvent,
        error: &EffectError,
        ctx: &MiddlewareContext,
    ) -> FailureClassification {
        let error_event = effect_error_event(event, error);
        let default = self
            .classify_call(std::slice::from_ref(&error_event), ctx)
            .0;
        let Some(classifier) = &self.failure_classification_classifier else {
            return default;
        };
        match classifier(error) {
            FailureHealth::Ignored => FailureClassification::Ignored,
            FailureHealth::CountedFailure => match default {
                FailureClassification::TransientFailure
                | FailureClassification::PermanentFailure => default,
                FailureClassification::RateLimited(_) if self.rate_limited_counts_as_failure => {
                    default
                }
                FailureClassification::RateLimited(_) => FailureClassification::TransientFailure,
                FailureClassification::Ignored | FailureClassification::Success => {
                    FailureClassification::PermanentFailure
                }
            },
        }
    }

    pub(in crate::middleware::control) fn is_slow_dependency_call(
        &self,
        dependency_elapsed: Duration,
    ) -> bool {
        match &self.failure_mode {
            CircuitBreakerFailureMode::RateBased {
                slow_call_duration_threshold: Some(threshold),
                ..
            } => dependency_elapsed >= *threshold,
            _ => false,
        }
    }

    pub(in crate::middleware::control) fn settle_unobserved_call(
        &self,
        ctx: &mut MiddlewareContext,
    ) {
        // The protected operation did execute, so it is an admitted request,
        // but framework/journal/coordination failures must not manufacture a
        // breaker success or failure sample.
        if let Ok(mut stats) = self.stats.lock() {
            stats.requests_processed += 1;
        }
        self.requests_total.fetch_add(1, Ordering::Relaxed);
        let call_duration = ctx
            .get::<crate::middleware::context_keys::EffectCallDurationNanos>()
            .copied()
            .map(Duration::from_nanos);
        if call_duration.is_some_and(|duration| self.is_slow_dependency_call(duration)) {
            self.slow_total.fetch_add(1, Ordering::Relaxed);
        }

        if ctx.get::<CircuitBreakerIsProbe>().copied().unwrap_or(false) {
            let _probe_gate = self
                .probe_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            drop(ctx.remove::<CircuitBreakerProbeSlot>());
        }
        self.maybe_emit_summary(ctx);
    }

    pub(in crate::middleware::control) fn settle_cancelled_in_flight(&self) {
        // Cancellation has no async outbox on which to emit evidence. It is
        // nevertheless an admitted physical attempt once the runtime receipt
        // reached Started, so count the request without inventing a health
        // sample. Any half-open probe lease is released by its context guard.
        if let Ok(mut stats) = self.stats.lock() {
            stats.requests_processed += 1;
        }
        self.requests_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Attempt an atomic state transition. Returns `true` if this call won
    /// the CAS race and the transition was applied, `false` if another thread
    /// already moved the state (or old == new).
    fn transition_to_inner(&self, new_state: CircuitState) -> (bool, Option<ChainEvent>) {
        assert_ne!(
            new_state,
            CircuitState::Open,
            "Open transitions require decision-point evidence"
        );
        let recovery_state_gate = self
            .effect_recovery_state_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.transition_to_inner_locked(&recovery_state_gate, new_state, None)
    }

    fn transition_to_open_inner(
        &self,
        evidence: CircuitBreakerOpenEvidence,
    ) -> (bool, Option<ChainEvent>) {
        let recovery_state_gate = self
            .effect_recovery_state_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.transition_to_inner_locked(&recovery_state_gate, CircuitState::Open, Some(evidence))
    }

    /// Apply a breaker transition while the caller holds the recovery state
    /// gate. Effect final admission uses this form so epoch validation and an
    /// Open-to-HalfOpen transition are one linearised decision.
    fn transition_to_inner_locked(
        &self,
        _recovery_state_gate: &MutexGuard<'_, ()>,
        new_state: CircuitState,
        open_evidence: Option<CircuitBreakerOpenEvidence>,
    ) -> (bool, Option<ChainEvent>) {
        assert_eq!(
            new_state == CircuitState::Open,
            open_evidence.is_some(),
            "only transitions into Open may carry opening evidence"
        );
        let old_state = self.current_state();
        if old_state == new_state {
            return (false, None);
        }

        // Atomically swap old → new so that concurrent callers cannot both
        // "win" the same transition and double-count time-in-state.
        if self
            .state
            .compare_exchange(
                old_state as u8,
                new_state as u8,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            // Another thread already moved the state; our transition is stale.
            return (false, None);
        }

        #[cfg(test)]
        self.pause_mid_transition();
        let (now, elapsed_in_old_state) = {
            let mut clock = self
                .clock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = Instant::now();
            let elapsed = clock.change(new_state, now);
            (now, elapsed)
        };

        let mut open_period = self.cooldown;
        match new_state {
            CircuitState::Open => {
                self.effect_recovery_open_epoch
                    .fetch_add(1, Ordering::SeqCst);
                self.opened_total.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut opened_at) = self.opened_at.lock() {
                    *opened_at = Some(now);
                }
                let mut period = self
                    .open_period
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if old_state == CircuitState::HalfOpen {
                    *period = self
                        .open_for_curve
                        .after_failed_probe(self.cooldown, *period);
                } else {
                    *period = self.cooldown;
                    *self
                        .outage_started_at
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(now);
                }
                open_period = *period;
            }
            CircuitState::Closed => {
                *self
                    .open_period
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = self.cooldown;
                *self
                    .outage_started_at
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
            }
            CircuitState::HalfOpen => {}
        }
        self.changes.notify_waiters();

        // Emit lifecycle event for state transition
        let event = match (old_state, new_state) {
            (CircuitState::Closed | CircuitState::HalfOpen, CircuitState::Open) => {
                let evidence = open_evidence
                    .expect("every transition into Open must carry decision-point evidence");
                ChainEventFactory::circuit_breaker_opened(
                    self.writer_id,
                    evidence.into_event_params(
                        self.unit.clone(),
                        self.surface.clone(),
                        open_period,
                    ),
                )
            }
            (CircuitState::Open, CircuitState::HalfOpen) => ChainEventFactory::execution_event(
                self.writer_id,
                ExecutionPayload::CircuitBreaker(CircuitBreakerFact::HalfOpen {
                    unit: self.unit.clone(),
                    surface: self.surface.clone(),
                    test_request_count: 0,
                }),
            ),
            (CircuitState::HalfOpen, CircuitState::Closed) => {
                let success_count = self.success_count.load(Ordering::Relaxed) as u64;
                let recovery_duration_ms = elapsed_in_old_state.as_millis() as u64;

                ChainEventFactory::execution_event(
                    self.writer_id,
                    ExecutionPayload::CircuitBreaker(CircuitBreakerFact::Closed {
                        unit: self.unit.clone(),
                        surface: self.surface.clone(),
                        success_count,
                        recovery_duration_ms,
                    }),
                )
            }
            _ => ChainEventFactory::execution_event(
                self.writer_id,
                ExecutionPayload::CircuitBreaker(CircuitBreakerFact::StateChanged {
                    unit: self.unit.clone(),
                    surface: self.surface.clone(),
                    from_state: old_state.into(),
                    to_state: new_state.into(),
                    timestamp: SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                }),
            ),
        };

        tracing::info!(
            "Circuit breaker state transition: {:?} -> {:?}",
            old_state,
            new_state
        );

        (true, Some(event))
    }

    /// Context-aware wrapper around [`transition_to_inner`] that writes the
    /// lifecycle event into the middleware context (the effect and handler
    /// paths). The FLOWIP-115a source control ports call `transition_to_inner`
    /// directly and defer the lifecycle event; the metrics snapshotter still
    /// reflects the transition.
    fn transition_to(&self, new_state: CircuitState, ctx: &mut MiddlewareContext) -> bool {
        let (transitioned, event) = self.transition_to_inner(new_state);
        if let Some(event) = event {
            ctx.write_control_event(event);
        }
        transitioned
    }

    fn transition_to_open(
        &self,
        evidence: CircuitBreakerOpenEvidence,
        ctx: &mut MiddlewareContext,
    ) -> bool {
        let (transitioned, event) = self.transition_to_open_inner(evidence);
        if let Some(event) = event {
            ctx.write_control_event(event);
        }
        transitioned
    }

    fn current_open_period(&self) -> Duration {
        *self
            .open_period
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn should_attempt_reset(&self) -> bool {
        let period = self.current_open_period();
        if let Ok(opened_at_guard) = self.opened_at.lock() {
            if let Some(opened_at) = *opened_at_guard {
                opened_at.elapsed() >= period
            } else {
                false
            }
        } else {
            false
        }
    }

    pub(in crate::middleware::control) fn effect_outage(&self) -> EffectOutage {
        let _state_gate = self
            .effect_recovery_state_gate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let admission = match self.current_state() {
            CircuitState::Closed => OutageAdmission::Closed,
            CircuitState::HalfOpen
                if self.probe_in_flight.load(Ordering::SeqCst)
                    < self.half_open_policy.permitted_probes.get() =>
            {
                OutageAdmission::ReopensAt(Instant::now())
            }
            CircuitState::HalfOpen => OutageAdmission::ProbeBusy,
            CircuitState::Open => {
                let period = self.current_open_period();
                let reopens_at = self
                    .opened_at
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .and_then(|opened_at| opened_at.checked_add(period))
                    .unwrap_or_else(Instant::now);
                OutageAdmission::ReopensAt(reopens_at)
            }
        };
        EffectOutage {
            admission,
            started_at: *self
                .outage_started_at
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        }
    }

    pub(in crate::middleware::control) fn changes(&self) -> Arc<tokio::sync::Notify> {
        self.changes.clone()
    }

    /// FLOWIP-115a: source-boundary admission, reusing the same state machine as
    /// the other typed breaker attachments without exposing policy details to
    /// the runtime.
    /// Reserves a probe slot in HalfOpen and returns an RAII guard that releases
    /// the slot on normal return or cancellation.
    fn source_admit(&self) -> SourceAdmit {
        match self.current_state() {
            CircuitState::Closed => SourceAdmit::Continue {
                guard: None,
                event: None,
            },
            CircuitState::Open => {
                if self.should_attempt_reset() {
                    let transition_event = {
                        let _probe_gate = self
                            .probe_gate
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        let (transitioned, event) =
                            self.transition_to_inner(CircuitState::HalfOpen);
                        if transitioned {
                            self.probe_generation.fetch_add(1, Ordering::SeqCst);
                            self.success_count.store(0, Ordering::Relaxed);
                        }
                        event
                    };
                    self.source_reserve_probe(transition_event)
                } else {
                    let period = self.current_open_period();
                    let cooldown_remaining = self
                        .opened_at
                        .lock()
                        .ok()
                        .and_then(|guard| *guard)
                        .map(|opened_at| period.saturating_sub(opened_at.elapsed()))
                        .unwrap_or(period);
                    SourceAdmit::Pause(cooldown_remaining)
                }
            }
            CircuitState::HalfOpen => self.source_reserve_probe(None),
        }
    }

    fn source_reserve_probe(&self, event: Option<ChainEvent>) -> SourceAdmit {
        let _probe_gate = self
            .probe_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let generation = self.probe_generation.load(Ordering::SeqCst);
        let permitted = self.half_open_policy.permitted_probes.get();
        let mut current = self.probe_in_flight.load(Ordering::SeqCst);
        loop {
            if current >= permitted {
                return SourceAdmit::Pause(Duration::from_millis(1));
            }
            match self.probe_in_flight.compare_exchange(
                current,
                current + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    if let Ok(mut pending) = self.source_pending_probe.lock() {
                        *pending = Some(generation);
                    }
                    return SourceAdmit::Continue {
                        guard: Some(SourceProbeGuard::new(
                            self.probe_in_flight.clone(),
                            self.source_pending_probe.clone(),
                            generation,
                        )),
                        event: event.map(Box::new),
                    };
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// FLOWIP-115a: classify one source-boundary poll outcome. A probe closes
    /// on success and reopens on failure; a Closed-state poll error counts
    /// toward opening through the configured failure mode.
    fn source_settle(&self, outcome: SourceOutcome) -> Option<ChainEvent> {
        if matches!(
            outcome,
            SourceOutcome::Success { .. } | SourceOutcome::Failure { .. }
        ) {
            if let Ok(mut stats) = self.stats.lock() {
                stats.requests_processed += 1;
            }
            self.requests_total.fetch_add(1, Ordering::Relaxed);
        }
        if matches!(
            outcome,
            SourceOutcome::Success { poll_duration }
                | SourceOutcome::Failure { poll_duration }
                if self.is_slow_dependency_call(poll_duration)
        ) {
            self.slow_total.fetch_add(1, Ordering::Relaxed);
        }

        let pending = self
            .source_pending_probe
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();

        if let Some(generation) = pending {
            let _probe_gate = self
                .probe_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());

            if generation == self.probe_generation.load(Ordering::SeqCst)
                && matches!(self.current_state(), CircuitState::HalfOpen)
            {
                return match outcome {
                    SourceOutcome::Success { .. } => {
                        self.success_count.fetch_add(1, Ordering::Relaxed);
                        self.successes_total.fetch_add(1, Ordering::Relaxed);
                        let (transitioned, event) = self.transition_to_inner(CircuitState::Closed);
                        if transitioned {
                            self.reset_health_after_successful_probe();
                        }
                        event
                    }
                    SourceOutcome::Failure { .. } => {
                        self.failures_total.fetch_add(1, Ordering::Relaxed);
                        self.transition_to_open_inner(
                            CircuitBreakerOpenEvidence::failed_half_open_probe(),
                        )
                        .1
                    }
                    SourceOutcome::Inconclusive | SourceOutcome::NotExecuted => None,
                };
            }
            return None;
        }

        match outcome {
            SourceOutcome::Success { poll_duration } => {
                self.successes_total.fetch_add(1, Ordering::Relaxed);
                if matches!(self.current_state(), CircuitState::Closed) {
                    return self.record_closed_outcome(false, Some(poll_duration));
                }
                None
            }
            SourceOutcome::Failure { poll_duration } => {
                self.failures_total.fetch_add(1, Ordering::Relaxed);
                if matches!(self.current_state(), CircuitState::Closed) {
                    return self.record_closed_outcome(true, Some(poll_duration));
                }
                None
            }
            SourceOutcome::Inconclusive | SourceOutcome::NotExecuted => None,
        }
    }

    /// Settle an admitted effect probe whose protected call was skipped or
    /// rejected by a later policy. No breaker outcome is classified.
    pub(in crate::middleware::control) fn settle_not_executed(&self, ctx: &mut MiddlewareContext) {
        if ctx.get::<CircuitBreakerIsProbe>().copied().unwrap_or(false) {
            let _probe_gate = self
                .probe_gate
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            drop(ctx.remove::<CircuitBreakerProbeSlot>());
        }
        self.maybe_emit_summary(ctx);
    }

    /// Reject Open and probe-busy calls with one stable framework cause.
    fn record_rejection(
        &self,
        ctx: &mut MiddlewareContext,
        reason: CircuitBreakerRejectionReason,
    ) -> MiddlewareAbortCause {
        // Track rejection for summaries.
        if let Ok(mut stats) = self.stats.lock() {
            stats.requests_rejected += 1;
        }
        self.rejections_total.fetch_add(1, Ordering::Relaxed);

        self.maybe_emit_summary(ctx);
        self.rejection_abort_cause(reason)
    }

    fn rejection_abort_cause(&self, reason: CircuitBreakerRejectionReason) -> MiddlewareAbortCause {
        let code = CircuitBreakerAbortCode::from_rejection_reason(reason);
        MiddlewareAbortCause {
            source: EffectFailureSource::new(CIRCUIT_BREAKER_ABORT_SOURCE),
            code: code.effect_code(),
            message: code.message(),
            retry: RetryDisposition::Retryable,
            event: None,
        }
    }

    fn maybe_emit_summary(&self, ctx: &mut MiddlewareContext) {
        let Ok(mut stats) = self.stats.try_lock() else {
            return;
        };
        let should_emit = stats.last_summary.elapsed() >= Duration::from_secs(10)
            || stats.requests_processed + stats.requests_rejected >= 1000;
        if should_emit {
            ctx.observe(ObservationRecord::CircuitBreakerSummary {
                unit: self.unit.clone(),
                surface: self.surface.clone(),
                window_duration_s: stats.last_summary.elapsed().as_secs(),
                requests_processed: stats.requests_processed,
                requests_rejected: stats.requests_rejected,
                observed_state: self.current_state().into(),
                consecutive_failures: self.failure_count.load(Ordering::SeqCst),
                rejection_rate: if stats.requests_processed + stats.requests_rejected > 0 {
                    stats.requests_rejected as f64
                        / (stats.requests_processed + stats.requests_rejected) as f64
                } else {
                    0.0
                },
            });
            stats.requests_processed = 0;
            stats.requests_rejected = 0;
            stats.last_summary = Instant::now();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::config::RateThreshold;
    use super::*;
    use obzenflow_core::event::payloads::execution_payload::{
        CircuitBreakerFact, ExecutionPayload,
    };
    use obzenflow_core::event::{ChainEventFactory, ChainPayload};
    use obzenflow_core::MiddlewareExecutionScope;
    use serde_json::json;

    fn event() -> ChainEvent {
        ChainEventFactory::data_event(
            WriterId::from(StageId::new()),
            "test.input",
            std::num::NonZeroU32::MIN,
            json!({}),
        )
    }

    #[derive(Debug, PartialEq)]
    struct OpenedEvidence {
        error_rate: f64,
        failure_count: u64,
        trigger: CircuitBreakerOpenTrigger,
        observed_calls: u64,
        slow_call_rate: Option<f64>,
        slow_call_count: Option<u64>,
    }

    fn opened_evidence(ctx: &MiddlewareContext) -> OpenedEvidence {
        ctx.control_events()
            .iter()
            .find_map(|event| match &event.payload {
                ChainPayload::Execution(ExecutionPayload::CircuitBreaker(
                    CircuitBreakerFact::Opened {
                        error_rate,
                        failure_count,
                        trigger,
                        observed_calls,
                        slow_call_rate,
                        slow_call_count,
                        ..
                    },
                )) => Some(OpenedEvidence {
                    error_rate: *error_rate,
                    failure_count: *failure_count,
                    trigger: *trigger,
                    observed_calls: *observed_calls,
                    slow_call_rate: *slow_call_rate,
                    slow_call_count: *slow_call_count,
                }),
                _ => None,
            })
            .expect("expected a circuit-breaker Opened event")
    }

    #[test]
    fn consecutive_failures_open_the_circuit() {
        let breaker = CircuitBreakerMiddleware::new(2);
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);

        breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut ctx);
        assert_eq!(breaker.current_state(), CircuitState::Closed);
        breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut ctx);

        assert_eq!(breaker.current_state(), CircuitState::Open);
        assert_eq!(breaker.requests_total.load(Ordering::Relaxed), 2);
        assert_eq!(breaker.failures_total.load(Ordering::Relaxed), 2);
        assert_eq!(
            opened_evidence(&ctx),
            OpenedEvidence {
                error_rate: 1.0,
                failure_count: 2,
                trigger: CircuitBreakerOpenTrigger::ConsecutiveFailures,
                observed_calls: 2,
                slow_call_rate: None,
                slow_call_count: None,
            }
        );
    }

    #[test]
    fn slow_calls_are_counted_per_physical_attempt() {
        let mut breaker = CircuitBreakerMiddleware::new(5);
        breaker.failure_mode = CircuitBreakerFailureMode::RateBased {
            window: FailureWindow::Count { size: 5 },
            failure_rate_threshold: None,
            slow_call_rate_threshold: Some(
                RateThreshold::checked(1.0, "slow_call_rate_threshold").unwrap(),
            ),
            slow_call_duration_threshold: Some(Duration::from_millis(10)),
            minimum_calls: NonZeroU32::new(1).unwrap(),
        };
        breaker.rate_window = Some(Arc::new(Mutex::new(FailureWindowState::new(5))));
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        ctx.insert::<crate::middleware::context_keys::EffectCallDurationNanos>(
            Duration::from_millis(10).as_nanos() as u64,
        );

        breaker.settle_classified_call(&FailureClassification::Success, &mut ctx);

        assert_eq!(breaker.slow_total.load(Ordering::Relaxed), 1);
        assert_eq!(breaker.current_state(), CircuitState::Open);
        assert_eq!(
            opened_evidence(&ctx),
            OpenedEvidence {
                error_rate: 0.0,
                failure_count: 0,
                trigger: CircuitBreakerOpenTrigger::SlowCallRate,
                observed_calls: 1,
                slow_call_rate: Some(1.0),
                slow_call_count: Some(1),
            }
        );
    }

    #[test]
    fn opened_event_reports_trigger_window_instead_of_cumulative_rate() {
        let mut breaker = CircuitBreakerMiddleware::new(5);
        breaker.failure_mode = CircuitBreakerFailureMode::RateBased {
            window: FailureWindow::Count { size: 5 },
            failure_rate_threshold: Some(
                RateThreshold::checked(0.6, "failure_rate_threshold").unwrap(),
            ),
            slow_call_rate_threshold: None,
            slow_call_duration_threshold: None,
            minimum_calls: NonZeroU32::new(5).unwrap(),
        };
        breaker.rate_window = Some(Arc::new(Mutex::new(FailureWindowState::new(5))));
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);

        // Lifetime totals end at 3/11, while the triggering window is 3/5.
        for _ in 0..8 {
            breaker.settle_classified_call(&FailureClassification::Success, &mut ctx);
        }
        for _ in 0..3 {
            breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut ctx);
        }

        assert_eq!(breaker.successes_total.load(Ordering::Relaxed), 8);
        assert_eq!(breaker.failures_total.load(Ordering::Relaxed), 3);
        assert_eq!(breaker.current_state(), CircuitState::Open);
        assert_eq!(
            opened_evidence(&ctx),
            OpenedEvidence {
                error_rate: 0.6,
                failure_count: 3,
                trigger: CircuitBreakerOpenTrigger::FailureRate,
                observed_calls: 5,
                slow_call_rate: None,
                slow_call_count: None,
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failed_half_open_probe_reports_its_own_opening_evidence() {
        let breaker = CircuitBreakerMiddleware::new(1);
        let mut initial_ctx =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut initial_ctx);
        tokio::time::advance(breaker.cooldown).await;

        let mut probe_ctx =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let epoch = breaker.effect_precheck(&mut probe_ctx, None).unwrap();
        assert!(matches!(
            breaker.effect_admit(&mut probe_ctx, EffectAdmissionFence::new(epoch, epoch)),
            crate::middleware::PolicyAdmission::Admit
        ));
        breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut probe_ctx);

        assert_eq!(breaker.current_state(), CircuitState::Open);
        assert_eq!(
            opened_evidence(&probe_ctx),
            OpenedEvidence {
                error_rate: 1.0,
                failure_count: 1,
                trigger: CircuitBreakerOpenTrigger::HalfOpenProbeFailure,
                observed_calls: 1,
                slow_call_rate: None,
                slow_call_count: None,
            }
        );
    }

    #[test]
    fn tiny_failure_rate_threshold_does_not_open_on_success_then_opens_on_failure() {
        let mut breaker = CircuitBreakerMiddleware::new(2);
        breaker.failure_mode = CircuitBreakerFailureMode::RateBased {
            window: FailureWindow::Count { size: 2 },
            failure_rate_threshold: Some(
                RateThreshold::checked(f64::MIN_POSITIVE, "failure_rate_threshold").unwrap(),
            ),
            slow_call_rate_threshold: None,
            slow_call_duration_threshold: None,
            minimum_calls: NonZeroU32::new(1).unwrap(),
        };
        breaker.rate_window = Some(Arc::new(Mutex::new(FailureWindowState::new(2))));
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);

        breaker.settle_classified_call(&FailureClassification::Success, &mut ctx);
        assert_eq!(breaker.current_state(), CircuitState::Closed);

        breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut ctx);
        assert_eq!(breaker.current_state(), CircuitState::Open);
    }

    #[test]
    fn tiny_slow_call_rate_threshold_remains_an_active_trigger() {
        let mut breaker = CircuitBreakerMiddleware::new(1);
        breaker.failure_mode = CircuitBreakerFailureMode::RateBased {
            window: FailureWindow::Count { size: 1 },
            failure_rate_threshold: None,
            slow_call_rate_threshold: Some(
                RateThreshold::checked(f64::MIN_POSITIVE, "slow_call_rate_threshold").unwrap(),
            ),
            slow_call_duration_threshold: Some(Duration::from_millis(10)),
            minimum_calls: NonZeroU32::new(1).unwrap(),
        };
        breaker.rate_window = Some(Arc::new(Mutex::new(FailureWindowState::new(1))));
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        ctx.insert::<crate::middleware::context_keys::EffectCallDurationNanos>(
            Duration::from_millis(10).as_nanos() as u64,
        );

        breaker.settle_classified_call(&FailureClassification::Success, &mut ctx);

        assert_eq!(breaker.slow_total.load(Ordering::Relaxed), 1);
        assert_eq!(breaker.current_state(), CircuitState::Open);
    }

    #[tokio::test(start_paused = true)]
    async fn successful_probe_starts_a_fresh_rate_window() {
        let mut breaker = CircuitBreakerMiddleware::new(5);
        breaker.failure_mode = CircuitBreakerFailureMode::RateBased {
            window: FailureWindow::Count { size: 5 },
            failure_rate_threshold: Some(
                RateThreshold::checked(0.6, "failure_rate_threshold").unwrap(),
            ),
            slow_call_rate_threshold: None,
            slow_call_duration_threshold: None,
            minimum_calls: NonZeroU32::new(5).unwrap(),
        };
        breaker.rate_window = Some(Arc::new(Mutex::new(FailureWindowState::new(5))));
        let mut closed_ctx =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);

        for _ in 0..2 {
            breaker.settle_classified_call(&FailureClassification::Success, &mut closed_ctx);
        }
        for _ in 0..3 {
            breaker
                .settle_classified_call(&FailureClassification::TransientFailure, &mut closed_ctx);
        }
        assert_eq!(breaker.current_state(), CircuitState::Open);

        tokio::time::advance(breaker.cooldown).await;
        let mut probe_ctx =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let epoch = breaker.effect_precheck(&mut probe_ctx, None).unwrap();
        assert!(matches!(
            breaker.effect_admit(&mut probe_ctx, EffectAdmissionFence::new(epoch, epoch)),
            crate::middleware::PolicyAdmission::Admit
        ));
        assert_eq!(breaker.current_state(), CircuitState::HalfOpen);

        breaker.settle_classified_call(&FailureClassification::Success, &mut probe_ctx);
        assert_eq!(breaker.current_state(), CircuitState::Closed);
        assert_eq!(
            breaker
                .rate_window
                .as_ref()
                .unwrap()
                .lock()
                .unwrap()
                .iter()
                .count(),
            0
        );

        let mut next_ctx =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        breaker.settle_classified_call(&FailureClassification::Success, &mut next_ctx);
        assert_eq!(
            breaker.current_state(),
            CircuitState::Closed,
            "a successful call after recovery must not reopen on stale failures"
        );
    }

    #[test]
    fn open_effect_path_returns_a_stable_framework_rejection() {
        let breaker = CircuitBreakerMiddleware::new(1);
        breaker
            .state
            .store(CircuitState::Open as u8, Ordering::SeqCst);
        *breaker.opened_at.lock().unwrap() = Some(Instant::now());
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);

        let cause = breaker
            .effect_precheck(&mut ctx, None)
            .expect_err("open breaker must reject with a typed cause");
        assert_eq!(cause.source.as_str(), CIRCUIT_BREAKER_ABORT_SOURCE);
        assert_eq!(cause.code.as_str(), "circuit_open");
    }

    #[test]
    fn busy_half_open_probe_returns_a_stable_framework_rejection() {
        let breaker = CircuitBreakerMiddleware::new(1);
        breaker
            .state
            .store(CircuitState::HalfOpen as u8, Ordering::SeqCst);
        let mut first = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let mut second =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let first_epoch = breaker.effect_precheck(&mut first, None).unwrap();
        let second_epoch = breaker.effect_precheck(&mut second, None).unwrap();

        assert!(matches!(
            breaker.effect_admit(
                &mut first,
                EffectAdmissionFence::new(first_epoch, first_epoch)
            ),
            crate::middleware::PolicyAdmission::Admit
        ));
        match breaker.effect_admit(
            &mut second,
            EffectAdmissionFence::new(second_epoch, second_epoch),
        ) {
            crate::middleware::PolicyAdmission::Reject(cause) => {
                assert_eq!(cause.source.as_str(), CIRCUIT_BREAKER_ABORT_SOURCE);
                assert_eq!(cause.code.as_str(), "probe_in_progress");
            }
            crate::middleware::PolicyAdmission::Admit => {
                panic!("a second concurrent half-open probe must be rejected")
            }
        }

        drop(first);
        let mut replacement =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let replacement_epoch = breaker.effect_precheck(&mut replacement, None).unwrap();
        assert!(matches!(
            breaker.effect_admit(
                &mut replacement,
                EffectAdmissionFence::new(replacement_epoch, replacement_epoch)
            ),
            crate::middleware::PolicyAdmission::Admit
        ));
    }

    fn growing_breaker() -> CircuitBreakerMiddleware {
        let mut breaker = CircuitBreakerMiddleware::with_cooldown_for_stage(
            1,
            Duration::from_millis(10),
            StageId::new(),
            StageKey::from("breaker"),
            ControlSurface::SourcePoll,
        );
        breaker.open_for_curve = OpenForCurve::Exponential {
            multiplier: 2.0,
            max_open_for: Duration::from_millis(25),
        };
        breaker
    }

    fn settle(breaker: &CircuitBreakerMiddleware, classification: FailureClassification) {
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        breaker.settle_classified_call(&classification, &mut ctx);
    }

    fn probe(
        breaker: &CircuitBreakerMiddleware,
        classification: FailureClassification,
    ) -> MiddlewareContext {
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let epoch = breaker.effect_precheck(&mut ctx, None).unwrap();
        assert!(matches!(
            breaker.effect_admit(&mut ctx, EffectAdmissionFence::new(epoch, epoch)),
            crate::middleware::PolicyAdmission::Admit
        ));
        breaker.settle_classified_call(&classification, &mut ctx);
        ctx
    }

    fn opened_cooldown_ms(ctx: &MiddlewareContext) -> Option<u64> {
        ctx.control_events()
            .iter()
            .find_map(|event| match &event.payload {
                ChainPayload::Execution(ExecutionPayload::CircuitBreaker(
                    CircuitBreakerFact::Opened { cooldown_ms, .. },
                )) => Some(*cooldown_ms),
                _ => None,
            })
    }

    #[tokio::test(start_paused = true)]
    async fn breaker_failed_probe_extends_open_period() {
        let breaker = growing_breaker();
        settle(&breaker, FailureClassification::TransientFailure);
        tokio::time::advance(Duration::from_millis(10)).await;

        probe(&breaker, FailureClassification::TransientFailure);

        assert_eq!(breaker.current_open_period(), Duration::from_millis(20));
        tokio::time::advance(Duration::from_millis(19)).await;
        assert!(!breaker.should_attempt_reset());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(breaker.should_attempt_reset());
    }

    #[tokio::test(start_paused = true)]
    async fn breaker_growth_beyond_cap_clamped() {
        let breaker = growing_breaker();
        settle(&breaker, FailureClassification::TransientFailure);
        for wait in [10, 20] {
            tokio::time::advance(Duration::from_millis(wait)).await;
            probe(&breaker, FailureClassification::TransientFailure);
        }

        assert_eq!(breaker.current_open_period(), Duration::from_millis(25));
    }

    #[tokio::test(start_paused = true)]
    async fn reopened_event_records_grown_cooldown() {
        let breaker = growing_breaker();
        let mut first = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut first);
        tokio::time::advance(Duration::from_millis(10)).await;

        let reopened = probe(&breaker, FailureClassification::TransientFailure);

        assert_eq!(opened_cooldown_ms(&first), Some(10));
        assert_eq!(opened_cooldown_ms(&reopened), Some(20));
    }

    #[tokio::test(start_paused = true)]
    async fn closed_breaker_resets_open_period() {
        let breaker = growing_breaker();
        settle(&breaker, FailureClassification::TransientFailure);
        tokio::time::advance(Duration::from_millis(10)).await;
        probe(&breaker, FailureClassification::TransientFailure);
        tokio::time::advance(Duration::from_millis(20)).await;
        probe(&breaker, FailureClassification::Success);
        assert_eq!(breaker.current_state(), CircuitState::Closed);

        let mut reopening =
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut reopening);

        assert_eq!(opened_cooldown_ms(&reopening), Some(10));
        assert_eq!(breaker.current_open_period(), Duration::from_millis(10));
    }

    #[tokio::test(start_paused = true)]
    async fn handle_returns_grown_period() {
        let breaker = growing_breaker();
        let member = breaker.handle_for(StageId::new());
        settle(&breaker, FailureClassification::TransientFailure);
        tokio::time::advance(Duration::from_millis(10)).await;

        probe(&breaker, FailureClassification::TransientFailure);

        assert_eq!(member.current_open_period(), Duration::from_millis(20));
        tokio::time::advance(Duration::from_millis(20)).await;
        let reopened = probe(&member, FailureClassification::TransientFailure);
        assert_eq!(opened_cooldown_ms(&reopened), Some(25));
    }

    #[tokio::test(start_paused = true)]
    async fn failed_probe_preserves_outage_start() {
        let breaker = growing_breaker();
        let outage_start = Instant::now();
        settle(&breaker, FailureClassification::TransientFailure);
        tokio::time::advance(Duration::from_millis(10)).await;

        probe(&breaker, FailureClassification::TransientFailure);

        assert_eq!(breaker.effect_outage().started_at, Some(outage_start));
        assert_eq!(
            breaker.effect_outage().admission,
            OutageAdmission::ReopensAt(Instant::now() + Duration::from_millis(20))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn reopening_after_close_restarts_outage() {
        let breaker = growing_breaker();
        settle(&breaker, FailureClassification::TransientFailure);
        tokio::time::advance(Duration::from_millis(10)).await;
        probe(&breaker, FailureClassification::Success);
        assert_eq!(breaker.effect_outage().started_at, None);

        tokio::time::advance(Duration::from_millis(5)).await;
        let second_outage = Instant::now();
        settle(&breaker, FailureClassification::TransientFailure);

        assert_eq!(breaker.effect_outage().started_at, Some(second_outage));
    }

    #[tokio::test(start_paused = true)]
    async fn source_breaker_failed_probe_lengthens_pause() {
        let breaker = growing_breaker();
        breaker.source_settle(SourceOutcome::Failure {
            poll_duration: Duration::ZERO,
        });
        assert!(matches!(
            breaker.source_admit(),
            SourceAdmit::Pause(pause) if pause == Duration::from_millis(10)
        ));
        tokio::time::advance(Duration::from_millis(10)).await;
        let SourceAdmit::Continue {
            guard: Some(guard), ..
        } = breaker.source_admit()
        else {
            panic!("the elapsed opening admits one source probe");
        };

        breaker.source_settle(SourceOutcome::Failure {
            poll_duration: Duration::ZERO,
        });
        drop(guard);

        assert!(matches!(
            breaker.source_admit(),
            SourceAdmit::Pause(pause) if pause == Duration::from_millis(20)
        ));
    }

    #[test]
    fn health_callback_observes_only_errors_and_cannot_reclassify_success() {
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut breaker = CircuitBreakerMiddleware::new(2);
        breaker.failure_classification_classifier = Some(Arc::new(move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            FailureHealth::Ignored
        }));
        let ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let input = event();

        assert_eq!(
            breaker.classify_call(&[], &ctx).0,
            FailureClassification::Success
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        assert_eq!(
            breaker.classify_effect_error(&input, &EffectError::Timeout("slow".to_string()), &ctx,),
            FailureClassification::Ignored
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    mod scrape {
        use super::*;
        use crate::middleware::control::{
            ControlPolicies, ControlPolicyTelemetryRegistry, PendingControlRegistration,
        };
        use crate::monitoring::test_support::{flow_app, scrape, series, unit_labels, value};
        use obzenflow_core::event::payloads::execution_payload::CircuitBreakerHealthClassification;
        use obzenflow_core::event::provenance::CircuitBreakerAccounting;
        use obzenflow_core::metrics::{ControlUnit, ControlUnitOwner};
        use obzenflow_core::FlowId;
        use std::sync::Barrier;

        const TIME_IN_STATE: &str = "obzenflow_circuit_breaker_time_in_state_seconds_total";

        fn payment() -> ControlSurface {
            ControlSurface::Effect {
                effect_type: "payment.authorize".into(),
            }
        }

        fn chat_completion() -> ControlSurface {
            ControlSurface::Effect {
                effect_type: "obzenflow.ai.chat_completion".into(),
            }
        }

        fn stage_unit(stage: StageId) -> ControlUnit {
            ControlUnit {
                owner: ControlUnitOwner::Stage(stage),
                surface: payment(),
            }
        }

        fn digest_unit() -> ControlUnit {
            ControlUnit {
                owner: ControlUnitOwner::Composite(StageKey::from("digest")),
                surface: chat_completion(),
            }
        }

        fn unit_breaker(unit: &ControlUnit, threshold: usize) -> CircuitBreakerMiddleware {
            CircuitBreakerMiddleware::with_cooldown_for_stage(
                threshold,
                Duration::from_secs(1),
                StageId::new(),
                StageKey::from("unit"),
                unit.surface.clone(),
            )
        }

        struct Registered {
            _policies: ControlPolicies,
            registry: Arc<ControlPolicyTelemetryRegistry>,
            policy: Arc<CircuitBreakerMiddleware>,
        }

        fn registered(unit: &ControlUnit, breaker: CircuitBreakerMiddleware) -> Registered {
            let policies = ControlPolicies::new();
            let registry = Arc::new(ControlPolicyTelemetryRegistry::new());
            let policy = Arc::new(breaker);
            policies
                .commit_batch(
                    vec![PendingControlRegistration::CircuitBreaker {
                        unit: unit.clone(),
                        policy: policy.clone(),
                    }],
                    Some(&registry),
                )
                .expect("one unit registers");
            Registered {
                _policies: policies,
                registry,
                policy,
            }
        }

        fn line(family: &str, labels: &str, value: impl std::fmt::Display) -> String {
            format!("{family}{{{labels}}} {value}")
        }

        fn times_in_state(output: &str) -> Vec<f64> {
            series(output, TIME_IN_STATE)
                .into_iter()
                .map(value)
                .collect()
        }

        #[tokio::test(start_paused = true)]
        async fn breaker_probe_in_flight_returns_half_open() {
            let (flow_id, stage) = (FlowId::new(), StageId::new());
            let unit = stage_unit(stage);
            let control = registered(&unit, unit_breaker(&unit, 1));
            let breaker = control.policy.handle_for(stage);
            settle(&breaker, FailureClassification::TransientFailure);
            tokio::time::advance(Duration::from_secs(1)).await;
            let mut probe =
                MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
            let epoch = breaker.effect_precheck(&mut probe, None).unwrap();
            assert!(matches!(
                breaker.effect_admit(&mut probe, EffectAdmissionFence::new(epoch, epoch)),
                crate::middleware::PolicyAdmission::Admit
            ));

            let output = scrape(
                Some(&control.registry),
                flow_app(flow_id, &[(stage, "authorize_payment")]),
            );

            assert_eq!(
                series(&output, "obzenflow_circuit_breaker_state"),
                [line(
                    "obzenflow_circuit_breaker_state",
                    &unit_labels(flow_id, "authorize_payment", Some(stage), &payment()),
                    0.5
                )]
            );
        }

        #[tokio::test(start_paused = true)]
        async fn registry_completed_stage_returns_final_totals() {
            let (flow_id, stage) = (FlowId::new(), StageId::new());
            let unit = stage_unit(stage);
            let control = registered(&unit, unit_breaker(&unit, 3));
            let breaker = control.policy.handle_for(stage);
            settle(&breaker, FailureClassification::Success);
            settle(&breaker, FailureClassification::TransientFailure);
            tokio::time::advance(Duration::from_secs(5)).await;
            drop(breaker);
            let app = flow_app(flow_id, &[(stage, "authorize_payment")]);

            let first = scrape(Some(&control.registry), app.clone());
            tokio::time::advance(Duration::from_secs(5)).await;
            let second = scrape(Some(&control.registry), app);

            assert_eq!(first, second);
            let labels = unit_labels(flow_id, "authorize_payment", Some(stage), &payment());
            assert_eq!(
                series(&second, "obzenflow_circuit_breaker_requests_total"),
                [line("obzenflow_circuit_breaker_requests_total", &labels, 2)]
            );
            assert_eq!(
                series(&second, TIME_IN_STATE),
                [
                    line(TIME_IN_STATE, &format!("{labels},state=\"closed\""), 5),
                    line(TIME_IN_STATE, &format!("{labels},state=\"open\""), 0),
                    line(TIME_IN_STATE, &format!("{labels},state=\"half_open\""), 0),
                ]
            );
        }

        #[tokio::test(start_paused = true)]
        async fn composite_member_handle_held_advances_time() {
            let (flow_id, map, reduce) = (FlowId::new(), StageId::new(), StageId::new());
            let unit = digest_unit();
            let control = registered(&unit, unit_breaker(&unit, 3));
            let map_handle = control.policy.handle_for(map);
            let reduce_handle = control.policy.handle_for(reduce);
            let app = flow_app(flow_id, &[(map, "digest__map"), (reduce, "digest__reduce")]);
            tokio::time::advance(Duration::from_secs(5)).await;
            drop(map_handle);

            let first = scrape(Some(&control.registry), app.clone());
            tokio::time::advance(Duration::from_secs(5)).await;
            let second = scrape(Some(&control.registry), app);

            let closed = format!(
                "{},state=\"closed\"",
                unit_labels(flow_id, "digest", None, &chat_completion())
            );
            assert_eq!(
                series(&first, TIME_IN_STATE)[0],
                line(TIME_IN_STATE, &closed, 5)
            );
            assert_eq!(
                series(&second, TIME_IN_STATE)[0],
                line(TIME_IN_STATE, &closed, 10)
            );
            drop(reduce_handle);
        }

        #[test]
        fn opened_total_reproduced_facts_adds_registry() {
            let (flow_id, stage) = (FlowId::new(), StageId::new());
            let unit = stage_unit(stage);
            let control = registered(&unit, unit_breaker(&unit, 1));
            settle(
                &control.policy.handle_for(stage),
                FailureClassification::TransientFailure,
            );
            let mut app = flow_app(flow_id, &[(stage, "authorize_payment")]);
            app.circuit_breaker_metrics.insert(
                unit,
                CircuitBreakerAccounting {
                    opened_total: 2,
                    calls_by_health: [(CircuitBreakerHealthClassification::TransientFailure, 2)]
                        .into(),
                    slow_total: 0,
                },
            );

            let output = scrape(Some(&control.registry), app);

            let labels = unit_labels(flow_id, "authorize_payment", Some(stage), &payment());
            assert_eq!(
                series(&output, "obzenflow_circuit_breaker_opened_total"),
                [line("obzenflow_circuit_breaker_opened_total", &labels, 3)]
            );
            assert_eq!(
                series(&output, "obzenflow_circuit_breaker_failures_total"),
                [line("obzenflow_circuit_breaker_failures_total", &labels, 3)]
            );
        }

        #[test]
        fn composite_mixed_members_returns_one_total() {
            let (flow_id, map, reduce) = (FlowId::new(), StageId::new(), StageId::new());
            let unit = digest_unit();
            let control = registered(&unit, unit_breaker(&unit, 1));
            let _map_handle = control.policy.handle_for(map);
            settle(
                &control.policy.handle_for(reduce),
                FailureClassification::TransientFailure,
            );
            let mut app = flow_app(flow_id, &[(map, "digest__map"), (reduce, "digest__reduce")]);
            app.circuit_breaker_metrics.insert(
                unit,
                CircuitBreakerAccounting {
                    opened_total: 2,
                    ..Default::default()
                },
            );

            let output = scrape(Some(&control.registry), app);

            assert_eq!(
                series(&output, "obzenflow_circuit_breaker_opened_total"),
                [line(
                    "obzenflow_circuit_breaker_opened_total",
                    &unit_labels(flow_id, "digest", None, &chat_completion()),
                    3
                )]
            );
        }

        #[test]
        fn opened_total_skipped_sample_omits_series() {
            let (flow_id, stage) = (FlowId::new(), StageId::new());
            let unit = stage_unit(stage);
            let control = registered(&unit, unit_breaker(&unit, 1));
            let mut app = flow_app(flow_id, &[(stage, "authorize_payment")]);
            app.circuit_breaker_state
                .insert(unit.clone(), RecordedCircuitState::Open);
            app.circuit_breaker_metrics.insert(
                unit,
                CircuitBreakerAccounting {
                    opened_total: 2,
                    ..Default::default()
                },
            );

            let busy = control.policy.clock.lock().unwrap();
            let output = scrape(Some(&control.registry), app);
            drop(busy);

            assert_eq!(
                output
                    .lines()
                    .filter(|line| line.contains("obzenflow_circuit_breaker_"))
                    .count(),
                0
            );
        }

        #[test]
        fn breaker_scrape_mid_transition_returns_monotonic() {
            let (flow_id, stage) = (FlowId::new(), StageId::new());
            let unit = stage_unit(stage);
            let control = registered(&unit, unit_breaker(&unit, 1));
            let breaker = control.policy.handle_for(stage);
            let gate = Arc::new(Barrier::new(2));
            *control.policy.transition_gate.lock().unwrap() = Some(gate.clone());
            let app = flow_app(flow_id, &[(stage, "authorize_payment")]);
            let pause = || std::thread::sleep(Duration::from_millis(5));

            let before = times_in_state(&scrape(Some(&control.registry), app.clone()));
            pause();
            let opening = std::thread::spawn(move || {
                settle(&breaker, FailureClassification::TransientFailure);
                breaker
            });
            gate.wait();
            pause();
            let during = times_in_state(&scrape(Some(&control.registry), app.clone()));
            gate.wait();
            let breaker = opening.join().unwrap();
            pause();
            let after = times_in_state(&scrape(Some(&control.registry), app));

            assert_eq!(breaker.current_state(), CircuitState::Open);
            assert_eq!([before.len(), during.len(), after.len()], [3, 3, 3]);
            for ((before, during), after) in before.iter().zip(&during).zip(&after) {
                assert!(
                    before <= during && during <= after,
                    "{before} <= {during} <= {after}"
                );
            }
        }

        #[test]
        fn scrape_concurrent_calls_returns_monotonic_totals() {
            let (flow_id, stage) = (FlowId::new(), StageId::new());
            let unit = stage_unit(stage);
            let control = registered(&unit, unit_breaker(&unit, 1_000));
            let app = flow_app(flow_id, &[(stage, "authorize_payment")]);
            let callers: Vec<_> = (0..4)
                .map(|caller| {
                    let breaker = control.policy.handle_for(stage);
                    std::thread::spawn(move || {
                        for call in 0..200 {
                            let classification = if (call + caller) % 3 == 0 {
                                FailureClassification::TransientFailure
                            } else {
                                FailureClassification::Success
                            };
                            settle(&breaker, classification);
                        }
                    })
                })
                .collect();
            let families = [
                "obzenflow_circuit_breaker_requests_total",
                "obzenflow_circuit_breaker_successes_total",
                "obzenflow_circuit_breaker_failures_total",
                TIME_IN_STATE,
            ];
            let mut last = vec![Vec::<f64>::new(); families.len()];
            let mut present = 0;
            while callers.iter().any(|caller| !caller.is_finished()) || present == 0 {
                let output = scrape(Some(&control.registry), app.clone());
                for (family, last) in families.iter().zip(&mut last) {
                    let values: Vec<f64> = series(&output, family).into_iter().map(value).collect();
                    if values.is_empty() {
                        continue;
                    }
                    present += 1;
                    for (previous, current) in last.iter().zip(&values) {
                        assert!(previous <= current, "{family}: {previous} <= {current}");
                    }
                    *last = values;
                }
            }
            for caller in callers {
                caller.join().unwrap();
            }
            let output = scrape(Some(&control.registry), app);
            assert_eq!(
                series(&output, "obzenflow_circuit_breaker_requests_total"),
                [line(
                    "obzenflow_circuit_breaker_requests_total",
                    &unit_labels(flow_id, "authorize_payment", Some(stage), &payment()),
                    800
                )]
            );
        }

        #[test]
        fn failures_total_rate_limited_call_returns_zero() {
            let (flow_id, stage) = (FlowId::new(), StageId::new());
            let unit = stage_unit(stage);
            let mut breaker = unit_breaker(&unit, 3);
            breaker.rate_limited_counts_as_failure = true;
            let control = registered(&unit, breaker);
            settle(
                &control.policy.handle_for(stage),
                FailureClassification::RateLimited(Duration::from_secs(1)),
            );

            let output = scrape(
                Some(&control.registry),
                flow_app(flow_id, &[(stage, "authorize_payment")]),
            );

            let labels = unit_labels(flow_id, "authorize_payment", Some(stage), &payment());
            assert_eq!(
                series(&output, "obzenflow_circuit_breaker_failures_total"),
                [line("obzenflow_circuit_breaker_failures_total", &labels, 0)]
            );
            assert_eq!(
                series(&output, "obzenflow_circuit_breaker_consecutive_failures"),
                [line(
                    "obzenflow_circuit_breaker_consecutive_failures",
                    &labels,
                    1
                )]
            );
        }

        #[test]
        fn breaker_fact_effect_unit_returns_surface() {
            let unit = stage_unit(StageId::new());
            let breaker = unit_breaker(&unit, 1);
            let mut ctx =
                MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);

            breaker.settle_classified_call(&FailureClassification::TransientFailure, &mut ctx);

            let surfaces: Vec<&ControlSurface> = ctx
                .control_events()
                .iter()
                .filter_map(|event| match &event.payload {
                    ChainPayload::Execution(ExecutionPayload::CircuitBreaker(fact)) => {
                        Some(fact.surface())
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(surfaces, [&payment()]);
        }
    }
}
