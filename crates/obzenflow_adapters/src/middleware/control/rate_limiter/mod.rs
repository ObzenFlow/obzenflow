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
//!   state, snapshot projection, and the cancellable `acquire_admission`
//!   helper). It is `ChainEvent`-free (AC20).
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
//! The limiter waits in one of two ways, depending on where it is attached. The
//! effect and source boundaries wait for a permit in the
//! [`admission_core::acquire_admission`] helper with `tokio::time::sleep`. A drain, an EOF,
//! a cancellation or a shutdown stops that wait. Hosted ingress is fail-fast. It never
//! waits while it holds a listener request. Production code places a limiter only through
//! the hook-declaration carrier. All paths use one implementation of the token bucket, the
//! accounting and the lifecycle events.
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

pub(in crate::middleware::control) use admission_core::RateLimitReservation;
use admission_core::{
    acquire_admission, acquire_reservation, AdmissionDecision, RateLimitDelayEvent, RateLimiterCore,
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
    measurements: Arc<UnitMeasurements>,
}

struct UnitMeasurements {
    core: Arc<RateLimiterCore>,
    unit: StageKey,
    surface: ControlSurface,
    recorder: OnceLock<Arc<dyn ObservationRecorder>>,
}

impl UnitMeasurements {
    fn new(core: Arc<RateLimiterCore>, unit: StageKey, surface: ControlSurface) -> Arc<Self> {
        Arc::new(Self {
            core,
            unit,
            surface,
            recorder: OnceLock::new(),
        })
    }

    fn offer(&self, reason: CaptureReason) {
        let Some(recorder) = self.recorder.get() else {
            return;
        };
        self.core.measure(|reading| {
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
        });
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
            measurements: UnitMeasurements::new(
                self.core.clone(),
                self.unit.clone(),
                self.surface.clone(),
            ),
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
        let core = Arc::new(RateLimiterCore::new(config));
        Self {
            measurements: UnitMeasurements::new(core.clone(), unit.clone(), surface.clone()),
            core,
            writer_id: WriterId::from(stage_id),
            unit,
            surface,
        }
    }

    pub(in crate::middleware::control) fn install_observation_recorder(
        &self,
        recorder: Arc<dyn ObservationRecorder>,
    ) {
        if self.measurements.recorder.set(recorder).is_ok() {
            self.measurements.offer(CaptureReason::Initial);
        }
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
                self.measurements.offer(CaptureReason::Record);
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
        let writer_id = self.writer_id;
        let holds = ctx.input_holds().cloned();
        let admission = acquire_admission(&self.core, |info: RateLimitDelayEvent| {
            ctx.write_control_event(delayed_event(writer_id, &self.unit, &self.surface, info));
        });
        match holds {
            Some(holds) => holds.wait_for_limiter(admission).await,
            None => admission.await,
        }
        self.measurements.offer(CaptureReason::Record);
    }

    pub(in crate::middleware::control) async fn reserve_permit_async(
        &self,
        ctx: &mut MiddlewareContext,
    ) -> RateLimitReservation {
        let writer_id = self.writer_id;
        let holds = ctx.input_holds().cloned();
        let reservation = acquire_reservation(&self.core, |info: RateLimitDelayEvent| {
            ctx.write_control_event(delayed_event(writer_id, &self.unit, &self.surface, info));
        });
        let reservation = match holds {
            Some(holds) => holds.wait_for_limiter(reservation).await,
            None => reservation.await,
        };
        reservation.offering_after_commit(self.measurements.clone())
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
        self.measurements.offer(CaptureReason::Record);
        decision
    }
}

impl Drop for RateLimiterMiddleware {
    fn drop(&mut self) {
        self.measurements.offer(CaptureReason::Final);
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
    use super::config::validated_rate_limiter_config;
    use super::*;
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
    fn contended_bucket_measurement_skipped() {
        let middleware = RateLimiterMiddleware::build_unregistered(
            StageId::new(),
            StageKey::from("limited"),
            ControlSurface::SourcePoll,
            validated_rate_limiter_config(10.0, Some(10.0), 1.0).unwrap(),
        );
        let core = middleware.core.clone();
        let bucket = core.bucket_for_test().lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let measuring = core.clone();
        let task = std::thread::spawn(move || {
            let mut measured = false;
            measuring.measure(|_| measured = true);
            tx.send(measured).unwrap();
        });
        assert!(!rx
            .recv_timeout(Duration::from_millis(100))
            .expect("a measurement must not wait for the bucket"));
        assert!(core.stats_for_test().try_lock().is_ok());
        drop(bucket);
        task.join().unwrap();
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
        assert_eq!(rx.recv_timeout(Duration::from_millis(100)).unwrap(), (0, 1));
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
        recorded: bool,
    ) -> Vec<(
        obzenflow_core::event::payloads::execution_payload::RateLimiterMode,
        obzenflow_core::event::payloads::execution_payload::RateLimiterMode,
    )> {
        use obzenflow_core::event::payloads::execution_payload::{
            ExecutionPayload, RateLimiterFact,
        };
        let middleware = test_middleware(StageId::new(), 100.0, Some(1000.0), 1.0);
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        if recorded {
            middleware.install_observation_recorder(
                execution.observation_recorder(FlowId::new(), StageId::new().into()),
            );
        }
        let mut changes = Vec::new();
        for events in [1200, 700, 700, 1200, 100, 100] {
            {
                let mut stats = middleware.core.stats_for_test().lock().unwrap();
                stats.events_window = events;
                stats.tokens_consumed_window = events as f64;
                stats.last_summary = Instant::now() - Duration::from_secs(10);
            }
            middleware.measurements.offer(CaptureReason::Record);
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
        let unrecorded = mode_changes(false);
        assert!(!unrecorded.is_empty());
        assert_eq!(mode_changes(true), unrecorded);
    }

    fn recorded_limiter() -> (RateLimiterMiddleware, RuntimeExecution) {
        let middleware = test_middleware(StageId::new(), 10.0, Some(10.0), 1.0);
        let execution = RuntimeExecution::new(RuntimeMode::Live, None);
        middleware.install_observation_recorder(
            execution.observation_recorder(FlowId::new(), StageId::new().into()),
        );
        (middleware, execution)
    }

    fn latest_capture(
        execution: &RuntimeExecution,
    ) -> (
        obzenflow_core::event::observability::CaptureStamp,
        obzenflow_core::event::observability::RateLimiterMeasurements,
    ) {
        use obzenflow_core::event::observability::ObservationSource;
        execution
            .observations()
            .snapshot()
            .into_iter()
            .find_map(|packet| {
                let capture = packet.capture;
                packet.records.into_iter().find_map(|record| match record {
                    ObservationRecord::RateLimiterMeasurements(measured) => {
                        Some((capture, measured))
                    }
                    _ => None,
                })
            })
            .expect("the limiter offers a record")
    }

    #[test]
    fn limiter_free_stop_returns_final_record() {
        let (middleware, execution) = recorded_limiter();
        assert_eq!(middleware.try_admit_ingress(1), None);

        drop(middleware);

        let (capture, measured) = latest_capture(&execution);
        assert_eq!(
            (capture.capture_reason, measured.events_total),
            (CaptureReason::Final, 1)
        );
    }

    #[test]
    fn limiter_busy_stop_keeps_earlier_record() {
        let (middleware, execution) = recorded_limiter();
        assert_eq!(middleware.try_admit_ingress(1), None);
        let earlier = latest_capture(&execution);
        let core = middleware.core.clone();
        let busy = core.stats_for_test().lock().unwrap();

        drop(middleware);
        drop(busy);

        assert_eq!(latest_capture(&execution), earlier);
    }

    #[test]
    fn limiter_concurrent_calls_returns_monotonic() {
        let middleware = test_middleware(StageId::new(), 1_000_000.0, Some(1_000_000.0), 1.0);
        let records = Arc::new(crate::middleware::control::CapturedRecords::default());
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

        let measured: Vec<_> = records
            .records()
            .into_iter()
            .filter_map(|record| match record {
                ObservationRecord::RateLimiterMeasurements(measured) => Some(measured),
                _ => None,
            })
            .collect();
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
