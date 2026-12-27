// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Rate limiting middleware: a token-bucket limiter that paces admission to a
//! protected live-I/O unit.
//!
//! ## Module layout (FLOWIP-115d)
//!
//! - [`admission_core`]: the surface-neutral admission core (`RateLimiterCore`,
//!   the token bucket, counters, deadline calculation, summary/pulse window
//!   state, and snapshot projection). It never waits, and it names no
//!   `ChainEvent`.
//! - [`config`]: configuration validation.
//! - [`telemetry`]: turns the core's plain-data outputs into durable
//!   observability `ChainEvent` lifecycle facts.
//! - [`hook_adapters`]: the carrier-bound source/effect/ingress
//!   adapters.
//! - [`factory`]: the inert `RateLimiter` value and `rate_limit` constructor; declaration and
//!   materialization are the sole production placement authority.
//!
//! This root module holds [`RateLimiterMiddleware`] and the helpers that the surface adapters
//! call. [`RateLimiterMiddleware`] holds the shell state of one limiter.
//!
//! ## Wait mechanism by placement (FLOWIP-114o, FLOWIP-115d)
//!
//! The limiter waits in one of two ways, depending on where it is attached. For the
//! effect and source boundaries, [`RateLimiterMiddleware`] waits for a permit with a Tokio
//! sleep. A drain, an EOF, a cancellation or a shutdown stops that wait. Hosted ingress is
//! fail-fast. It never waits while it holds a listener request. Production code places a
//! limiter only through the hook-declaration carrier. All paths use one implementation of the
//! token bucket, the accounting and the lifecycle events.
//!
//! ## No global bucket (FLOWIP-114o Q6, FLOWIP-050d)
//!
//! Each limiter attachment owns its own `RateLimiterCore`. Attaching the same
//! `rate_limit(N)` definition to a source and to an effect yields independent
//! buckets. There is
//! no process-wide bucket. Each quota applies to one protected dependency.
//!
//! ## Admission accounting (FLOWIP-114m, FLOWIP-114o)
//!
//! Counters increment at admission, not at committed output. On finite sources
//! the limiter charges only successful non-empty batches; EOF, empty batches,
//! and source errors consume no token, increment no admission counter, and emit
//! no `Delayed` event. On async sources a drain may abandon an in-flight wait
//! after the one-shot `Delayed` event has been emitted but before a token is
//! consumed, so the abandoned poll charges no token; `delayed_total` and
//! `events_total` are independent counters.

use obzenflow_core::event::observability::{
    CaptureReason, ObservationRecord, ObservationRecorder, RateLimiterMeasurements,
};
use obzenflow_core::event::payloads::execution_payload::RateLimiterFact;
mod admission_core;
mod config;
mod factory;
mod hook_adapters;
mod telemetry;

use admission_core::{
    AdmissionDecision, RateLimitDelayEvent, RateLimitReservation, RateLimiterCore,
    RateLimiterCoreSnapshot,
};
use config::ValidatedRateLimiterConfig;
use telemetry::{delayed_event, rate_limiter_event};

use crate::middleware::control::policies::PendingControlRegistration;
use crate::middleware::{
    MaterializationClaim, MiddlewareContext, MiddlewareMaterializationContext,
};

use obzenflow_core::metrics::ControlSurface;
use obzenflow_core::{StageId, StageKey, WriterId};
use std::sync::{Arc, OnceLock};
// FLOWIP-114o: the limiter's token-bucket refill and stats windows read
// `tokio::time::Instant` so Tokio paused time advances them in deterministic
// tests. Under a normal runtime this tracks real time; outside a runtime
// `Instant::now()` falls back to the std clock. `Duration` stays from std.
use tokio::time::Instant;
use tracing::info;

pub use config::RateLimiterConfigError;
pub use factory::{rate_limit, RateLimiter};

/// Marker type for the rate-limiter override-key family. Kept in the module root
/// so its type path (and the derived family label) is stable across the
/// FLOWIP-115d decomposition.
pub struct RateLimiterFamily;

/// Rate limiting middleware using token bucket algorithm.
///
/// A thin shell over [`RateLimiterCore`]: it owns the writer identity and turns
/// the core's plain-data admission and summary outputs into durable
/// `ChainEvent` lifecycle facts. The surface adapters in [`hook_adapters`] hold
/// an `Arc<RateLimiterMiddleware>` and delegate into the inherent helpers below.
pub struct RateLimiterMiddleware {
    core: Arc<RateLimiterCore>,
    /// Writer identity used for durable observability/control events.
    ///
    /// This must match the stage's writer_id so vector-clock watermarks and
    /// stage attribution remain correct in downstream consumers.
    writer_id: WriterId,
    unit: StageKey,
    surface: ControlSurface,
    recorder: OnceLock<Arc<dyn ObservationRecorder>>,
}

#[must_use = "an uncommitted rate-limit permit is cancelled on drop"]
pub(in crate::middleware::control) struct RateLimitPermit {
    reservation: RateLimitReservation,
    limiter: Arc<RateLimiterMiddleware>,
}

impl RateLimitPermit {
    pub(in crate::middleware::control) fn commit(self) {
        self.reservation.commit();
        self.limiter.offer_measurements(CaptureReason::Record);
    }
}

impl RateLimiterMiddleware {
    pub(crate) fn label(&self) -> &'static str {
        "rate_limiter"
    }

    pub(in crate::middleware::control) fn handle_for(&self, stage_id: StageId) -> Self {
        Self {
            core: self.core.clone(),
            writer_id: WriterId::from(stage_id),
            unit: self.unit.clone(),
            surface: self.surface.clone(),
            recorder: OnceLock::new(),
        }
    }

    pub(in crate::middleware::control) fn new(
        stage_id: StageId,
        config: ValidatedRateLimiterConfig,
        context: &MiddlewareMaterializationContext<'_>,
        claimant: MaterializationClaim,
    ) -> Result<Self, String> {
        // FLOWIP-120i: under strict replay the limiter is constructed because
        // topology and contracts must match the recorded run, but it consumes
        // no live tokens and moves no admission state. The setup log must not
        // read like live policy activity.
        let strict_replay = crate::middleware::strict_replay_active();
        info!(
            events_per_second = config.events_per_second,
            burst_capacity = config.burst_capacity,
            cost_per_event = config.cost_per_event,
            initial_tokens = config.burst_capacity,
            run_mode = if strict_replay { "replay" } else { "live" },
            strict_replay,
            "{}",
            if strict_replay {
                "Created rate limiter middleware (configured for topology validation; live accounting suppressed)"
            } else {
                "Created rate limiter middleware"
            }
        );

        let surface = context.control_surface();
        let middleware = Arc::new(Self::build_unregistered(
            stage_id,
            context.unit_name(),
            surface.clone(),
            config,
        ));
        context
            .stage_control_registration(
                claimant,
                PendingControlRegistration::RateLimiter {
                    stage_id,
                    surface,
                    policy: middleware.clone(),
                },
            )
            .map_err(|error| error.to_string())?;

        Ok(middleware.handle_for(stage_id))
    }

    fn build_unregistered(
        stage_id: StageId,
        unit: StageKey,
        surface: ControlSurface,
        config: ValidatedRateLimiterConfig,
    ) -> Self {
        Self {
            core: Arc::new(RateLimiterCore::new(config)),
            writer_id: WriterId::from(stage_id),
            unit,
            surface,
            recorder: OnceLock::new(),
        }
    }

    pub(in crate::middleware::control) fn install_observation_recorder(
        &self,
        recorder: Arc<dyn ObservationRecorder>,
    ) {
        if self.recorder.set(recorder).is_ok() {
            self.offer_measurements(CaptureReason::Initial);
        }
    }

    fn offer_measurements(&self, reason: CaptureReason) {
        let Some(recorder) = self.recorder.get() else {
            return;
        };
        self.core
            .measure(|reading| self.offer_reading(recorder, reading, reason));
    }

    fn offer_reading(
        &self,
        recorder: &Arc<dyn ObservationRecorder>,
        reading: RateLimiterCoreSnapshot,
        reason: CaptureReason,
    ) {
        recorder.observe_with_reason(
            ObservationRecord::RateLimiterMeasurements(RateLimiterMeasurements {
                unit: self.unit.clone(),
                surface: self.surface.clone(),
                capture: None,
                events_total: reading.events_total,
                delayed_total: reading.delayed_total,
                tokens_consumed_total: reading.tokens_consumed_total,
                delay_seconds_total: reading.delay_seconds_total,
                bucket_tokens: reading.bucket_tokens,
                bucket_capacity: reading.bucket_capacity,
                utilization: reading.utilization,
            }),
            reason,
        );
    }

    fn limit_rate(&self) -> f64 {
        self.core.limit_rate()
    }

    pub(in crate::middleware::control) fn permit_wait(&self) -> std::time::Duration {
        self.core.permit_wait_at(Instant::now())
    }

    fn maybe_emit_activity_pulse(&self, ctx: &mut MiddlewareContext) {
        if let Some(pulse) = self.core.take_due_pulse(Instant::now()) {
            ctx.observe(ObservationRecord::RateLimiterActivity {
                unit: self.unit.clone(),
                surface: self.surface.clone(),
                window_ms: pulse.window_ms,
                delayed_events: pulse.delayed_events,
                delay_ms_total: pulse.delay_ms_total,
                delay_ms_max: pulse.delay_ms_max,
                limit_rate: self.limit_rate(),
            });
        }
    }

    fn maybe_emit_summary(&self, ctx: &mut MiddlewareContext) {
        if let Some(summary) = self.core.take_due_summary(Instant::now()) {
            if let Some((from, to)) = summary.mode_change {
                ctx.write_control_event(rate_limiter_event(
                    self.writer_id,
                    RateLimiterFact::ModeChange {
                        unit: self.unit.clone(),
                        surface: self.surface.clone(),
                        mode_from: from.into(),
                        mode_to: to.into(),
                        limit_rate: self.limit_rate(),
                    },
                ));
                self.offer_measurements(CaptureReason::Record);
            }
            ctx.observe(ObservationRecord::RateLimiterUtilisation {
                unit: self.unit.clone(),
                surface: self.surface.clone(),
                utilization_percent: summary.utilization_percent,
                events_in_window: summary.events_in_window,
                window_size_ms: summary.window_size_ms,
            });
        }
    }

    async fn acquire_permit_async(&self, ctx: &mut MiddlewareContext) {
        self.reserve(ctx).await.commit();
        self.offer_measurements(CaptureReason::Record);
    }

    pub(in crate::middleware::control) async fn reserve_permit_async(
        self: &Arc<Self>,
        ctx: &mut MiddlewareContext,
    ) -> RateLimitPermit {
        RateLimitPermit {
            reservation: self.reserve(ctx).await,
            limiter: Arc::clone(self),
        }
    }

    async fn reserve(&self, ctx: &mut MiddlewareContext) -> RateLimitReservation {
        let cost = self.core.cost_per_event();
        let mut delay = match self.core.try_reserve_at(cost, Instant::now()) {
            Ok(reservation) => return reservation,
            Err(delay) => delay,
        };
        let delay_ms = delay.as_millis() as u64;
        let first_delay = RateLimitDelayEvent {
            delay_ms,
            current_rate: self.core.note_first_delay(delay_ms),
            limit_rate: self.limit_rate(),
        };
        ctx.write_control_event(delayed_event(
            self.writer_id,
            &self.unit,
            &self.surface,
            first_delay,
        ));
        let holds = ctx.input_holds().cloned().unwrap_or_default();
        loop {
            let started = Instant::now();
            holds
                .wait_for_limiter(&self.unit, &self.surface, delay)
                .await;
            self.core.record_waited(started.elapsed());
            delay = match self.core.try_reserve_at(cost, Instant::now()) {
                Ok(reservation) => return reservation,
                Err(delay) => delay,
            };
        }
    }

    pub(in crate::middleware::control) fn observe_resilience_attempt(
        &self,
        ctx: &mut MiddlewareContext,
    ) {
        self.observe_call(ctx);
    }

    fn observe_call(&self, ctx: &mut MiddlewareContext) {
        self.maybe_emit_activity_pulse(ctx);
        self.maybe_emit_summary(ctx);
    }

    /// FLOWIP-115d: fail-fast ingress admission. Non-blocking: it never waits for
    /// a token while a listener request is held. Charges one token per
    /// validation-accepted event on accept. Returns `None` when admitted (token
    /// consumed) or `Some(retry_after)` when the token bucket would wait.
    fn try_admit_ingress(&self, event_count: u64) -> Option<std::time::Duration> {
        let cost = (event_count.max(1)) as f64 * self.core.cost_per_event();
        let decision = match self.core.try_admit_at(cost, Instant::now()) {
            AdmissionDecision::Admitted => {
                self.core.record_admitted(cost);
                None
            }
            AdmissionDecision::WouldWait { retry_after } => Some(retry_after),
        };
        self.offer_measurements(CaptureReason::Record);
        decision
    }
}

impl Drop for RateLimiterMiddleware {
    fn drop(&mut self) {
        let Some(recorder) = self.recorder.get() else {
            return;
        };
        self.core
            .try_measure(|reading| self.offer_reading(recorder, reading, CaptureReason::Final));
    }
}

#[cfg(test)]
fn test_middleware(
    stage_id: StageId,
    events_per_second: f64,
    burst_capacity: Option<f64>,
    cost_per_event: f64,
) -> RateLimiterMiddleware {
    let validated =
        config::validated_rate_limiter_config(events_per_second, burst_capacity, cost_per_event)
            .expect("test middleware configuration should be valid");
    RateLimiterMiddleware::build_unregistered(
        stage_id,
        StageKey::from("limited"),
        ControlSurface::SourcePoll,
        validated,
    )
}

#[cfg(test)]
mod tests {
    use super::admission_core::RateLimiterMode;
    use super::*;
    use crate::middleware::control::test_support::{OfferedRecords, UnitRecords};
    use obzenflow_core::event::observability::ObservationRecord;
    use obzenflow_core::{FlowId, MiddlewareExecutionScope};
    use obzenflow_runtime::execution::{RuntimeExecution, RuntimeMode};
    use obzenflow_runtime::metrics::observations::ObservationRegistry;
    use std::time::Duration;

    use obzenflow_core::event::chain_event::ChainPayload;

    #[test]
    fn test_rate_limiter_default_effective_capacity_is_at_least_one_weighted_event() {
        let middleware = test_middleware(StageId::new(), 2.0, None, 5.0);

        let bucket = middleware.core.bucket_for_test().lock().unwrap();
        assert!((bucket.capacity - 5.0).abs() < f64::EPSILON);
        assert!((bucket.tokens - 5.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_rate_limiter_limit_rate_matches_weighted_config() {
        let middleware = test_middleware(StageId::new(), 10.0, Some(20.0), 2.0);

        assert!((middleware.limit_rate() - 5.0).abs() < 1e-6);
    }

    fn observation_context() -> (MiddlewareContext, Arc<ObservationRegistry>) {
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        let recorder = execution.observation_recorder(FlowId::new(), StageId::new().into());
        (
            MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary)
                .with_observation_recorder(recorder),
            execution.observations().clone(),
        )
    }

    fn samples(observations: &ObservationRegistry) -> Vec<ObservationRecord> {
        use obzenflow_core::event::observability::ObservationSource;
        observations
            .snapshot()
            .into_iter()
            .flat_map(|packet| packet.records)
            .collect()
    }

    #[test]
    fn admission_contended_lock_offers_events_total() {
        let middleware = Arc::new(test_middleware(StageId::new(), 10.0, Some(10.0), 1.0));
        let records = UnitRecords::new();
        let stage_id = StageId::new();
        middleware.install_observation_recorder(records.recorder(stage_id));
        middleware.core.record_admitted(1.0);
        let bucket = middleware.core.bucket_for_test().lock().unwrap();
        let offering = middleware.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let task = std::thread::spawn(move || {
            offering.offer_measurements(CaptureReason::Record);
            tx.send(()).unwrap();
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "the offer waits for the bucket"
        );

        drop(bucket);
        task.join().unwrap();

        assert_eq!(
            records
                .limiter(stage_id)
                .map(|reading| reading.events_total),
            Some(1)
        );
    }

    #[cfg(feature = "test-support")]
    mod wait_marks {
        use super::*;
        use crate::middleware::control::test_support::ticking_stage::{ticks, TickingStage};
        use obzenflow_core::event::observability::StageActivityKind;
        use obzenflow_core::metrics::UnitActivity;

        async fn first_permit() -> (TickingStage, RateLimiterMiddleware, MiddlewareContext) {
            let limiter = test_middleware(StageId::new(), 0.2, Some(1.0), 1.0);
            let stage = TickingStage::new();
            let mut ctx =
                MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary)
                    .with_input_holds(stage.holds.clone());
            limiter.acquire_permit_async(&mut ctx).await;
            (stage, limiter, ctx)
        }

        #[tokio::test(start_paused = true)]
        async fn limiter_ready_permit_skips_mark() {
            let (stage, ..) = first_permit().await;

            ticks(2).await;

            assert!(stage.seconds(StageActivityKind::Polling) > 0.0);
            assert_eq!(stage.reading(UnitActivity::WaitingForLimiter), None);
        }

        #[tokio::test(start_paused = true)]
        async fn limiter_empty_bucket_marks_wait() {
            let (stage, limiter, mut ctx) = first_permit().await;
            let waiting = tokio::spawn(async move { limiter.acquire_permit_async(&mut ctx).await });
            tokio::task::yield_now().await;

            ticks(2).await;
            assert_eq!(stage.reading(UnitActivity::WaitingForLimiter), Some(true));

            ticks(4).await;
            waiting.await.expect("the wait ends");
            assert_eq!(stage.reading(UnitActivity::WaitingForLimiter), Some(false));
        }
    }

    #[test]
    fn test_rate_limiter_summary_does_not_require_bucket_lock() {
        let middleware = Arc::new(test_middleware(StageId::new(), 10.0, Some(10.0), 1.0));
        {
            let mut stats = middleware.core.stats_for_test().lock().unwrap();
            stats.events_window = 1;
            stats.last_summary = Instant::now() - Duration::from_secs(11);
        }
        let bucket = middleware.core.bucket_for_test().lock().unwrap();
        let other = middleware.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        let task = std::thread::spawn(move || {
            let (mut ctx, observations) = observation_context();
            other.maybe_emit_summary(&mut ctx);
            tx.send((ctx.control_events().len(), samples(&observations).len()))
                .unwrap();
        });
        assert_eq!(rx.recv_timeout(Duration::from_secs(10)).unwrap(), (0, 1));
        drop(bucket);
        task.join().unwrap();
    }

    #[test]
    fn test_rate_limiter_mode_hysteresis_transitions() {
        use obzenflow_core::event::observability::ObservationRecord;
        use obzenflow_core::event::payloads::execution_payload::{
            ExecutionPayload, RateLimiterFact, RateLimiterMode as WireMode,
        };
        let middleware = test_middleware(StageId::new(), 100.0, Some(1000.0), 1.0);
        for (events, transition) in [
            (1200, Some((WireMode::Normal, WireMode::Limiting))),
            (700, None),
            (700, Some((WireMode::Limiting, WireMode::Normal))),
        ] {
            {
                let mut stats = middleware.core.stats_for_test().lock().unwrap();
                stats.events_window = events;
                stats.tokens_consumed_window = events as f64;
                stats.last_summary = Instant::now() - Duration::from_secs(10);
            }
            let (mut ctx, observations) = observation_context();
            middleware.maybe_emit_summary(&mut ctx);
            assert_eq!(
                ctx.control_events().len(),
                usize::from(transition.is_some())
            );
            if let Some((from, to)) = transition {
                let ChainPayload::Execution(ExecutionPayload::RateLimiter(
                    RateLimiterFact::ModeChange {
                        unit,
                        mode_from,
                        mode_to,
                        limit_rate,
                        ..
                    },
                )) = &ctx.control_events()[0].payload
                else {
                    panic!("typed mode change");
                };
                assert_eq!((*mode_from, *mode_to), (from, to));
                assert_eq!(unit.as_str(), "limited");
                assert_eq!(*limit_rate, 100.0);
            }
            let measured = samples(&observations);
            let ObservationRecord::RateLimiterUtilisation {
                utilization_percent,
                events_in_window,
                window_size_ms,
                ..
            } = &measured[0]
            else {
                panic!("typed utilisation");
            };
            assert!((utilization_percent - events as f64 / 10.0).abs() < 0.1);
            assert_eq!(*events_in_window, events);
            assert!(*window_size_ms >= 10_000);
        }
        let stats = middleware.core.stats_for_test().lock().unwrap();
        assert_eq!(stats.mode, RateLimiterMode::Normal);
        assert_eq!(stats.exit_hold_count, 0);
    }

    #[test]
    fn test_rate_limiter_activity_pulse_emission() {
        use obzenflow_core::event::observability::ObservationRecord;
        let middleware = test_middleware(StageId::new(), 5.0, Some(10.0), 1.0);
        {
            let mut stats = middleware.core.stats_for_test().lock().unwrap();
            stats.pulse_window_start = Instant::now() - Duration::from_secs(1);
            stats.pulse_delayed_events = 3;
            stats.pulse_delay_ms_total = 450;
            stats.pulse_delay_ms_max = 200;
        }
        let (mut ctx, observations) = observation_context();
        middleware.maybe_emit_activity_pulse(&mut ctx);
        assert!(ctx.control_events().is_empty());
        let measured = samples(&observations);
        let ObservationRecord::RateLimiterActivity {
            window_ms,
            delayed_events,
            delay_ms_total,
            delay_ms_max,
            limit_rate,
            ..
        } = &measured[0]
        else {
            panic!("typed activity pulse");
        };
        assert_eq!(*window_ms, super::admission_core::ACTIVITY_PULSE_WINDOW_MS);
        assert_eq!(
            (*delayed_events, *delay_ms_total, *delay_ms_max),
            (3, 450, 200)
        );
        assert_eq!(*limit_rate, 5.0);
        let stats = middleware.core.stats_for_test().lock().unwrap();
        assert_eq!(
            (
                stats.pulse_delayed_events,
                stats.pulse_delay_ms_total,
                stats.pulse_delay_ms_max
            ),
            (0, 0, 0)
        );
    }

    fn mode_changes(
        middleware: &RateLimiterMiddleware,
    ) -> Vec<(
        obzenflow_core::event::payloads::execution_payload::RateLimiterMode,
        obzenflow_core::event::payloads::execution_payload::RateLimiterMode,
    )> {
        use obzenflow_core::event::payloads::execution_payload::{
            ExecutionPayload, RateLimiterFact,
        };
        let mut changes = Vec::new();
        for events in [1200, 700, 700, 1200, 100, 100] {
            {
                let mut stats = middleware.core.stats_for_test().lock().unwrap();
                stats.events_window = events;
                stats.tokens_consumed_window = events as f64;
                stats.last_summary = Instant::now() - Duration::from_secs(10);
            }
            middleware.offer_measurements(CaptureReason::Record);
            let mut ctx =
                MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
            middleware.maybe_emit_summary(&mut ctx);
            changes.extend(
                ctx.control_events()
                    .iter()
                    .filter_map(|event| match &event.payload {
                        ChainPayload::Execution(ExecutionPayload::RateLimiter(
                            RateLimiterFact::ModeChange {
                                mode_from, mode_to, ..
                            },
                        )) => Some((*mode_from, *mode_to)),
                        _ => None,
                    }),
            );
        }
        changes
    }

    #[test]
    fn limiter_recorder_installed_returns_same_modes() {
        let unrecorded = test_middleware(StageId::new(), 100.0, Some(1000.0), 1.0);
        let recorded = test_middleware(StageId::new(), 100.0, Some(1000.0), 1.0);
        recorded.install_observation_recorder(Arc::new(OfferedRecords::default()));
        let expected = mode_changes(&unrecorded);
        assert!(!expected.is_empty());
        assert_eq!(mode_changes(&recorded), expected);
    }

    #[test]
    fn limiter_free_stop_returns_final_record() {
        let stage_id = StageId::new();
        let middleware = test_middleware(stage_id, 10.0, Some(10.0), 1.0);
        let records = UnitRecords::new();
        middleware.install_observation_recorder(records.recorder(stage_id));
        assert_eq!(middleware.try_admit_ingress(1), None);

        drop(middleware);

        let measured = records
            .limiter(stage_id)
            .expect("the limiter offers a record");
        assert_eq!(
            (
                measured.capture.map(|capture| capture.capture_reason),
                measured.events_total
            ),
            (Some(CaptureReason::Final), 1)
        );
    }

    #[test]
    fn limiter_busy_stop_keeps_earlier_record() {
        let stage_id = StageId::new();
        let middleware = test_middleware(stage_id, 10.0, Some(10.0), 1.0);
        let records = UnitRecords::new();
        middleware.install_observation_recorder(records.recorder(stage_id));
        assert_eq!(middleware.try_admit_ingress(1), None);
        let earlier = records
            .limiter(stage_id)
            .expect("the limiter offers a record");
        let core = middleware.core.clone();
        let busy = core.stats_for_test().lock().unwrap();

        drop(middleware);
        drop(busy);

        assert_eq!(records.limiter(stage_id), Some(earlier));
    }

    #[test]
    fn limiter_concurrent_calls_returns_monotonic() {
        let middleware = test_middleware(StageId::new(), 1_000_000.0, Some(1_000_000.0), 1.0);
        let records = Arc::new(OfferedRecords::default());
        middleware.install_observation_recorder(records.clone());

        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..250 {
                        middleware.try_admit_ingress(1);
                    }
                });
            }
        });

        let measured = records.limiters();
        assert!(measured.len() > 1);
        for pair in measured.windows(2) {
            let (earlier, later) = (&pair[0], &pair[1]);
            assert!(
                earlier.events_total <= later.events_total
                    && earlier.delayed_total <= later.delayed_total
                    && earlier.tokens_consumed_total <= later.tokens_consumed_total
                    && earlier.delay_seconds_total <= later.delay_seconds_total,
                "{earlier:?} then {later:?}"
            );
        }
    }
}
