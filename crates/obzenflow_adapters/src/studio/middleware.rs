// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Factual revisions and selected measurements are independent Studio updates.

use super::messages::*;
use obzenflow_core::event::journal_record::ChainJournalRecord;
use obzenflow_core::event::observability::{ObservabilityContext, ObservationRecord};
use obzenflow_core::event::payloads::execution_payload::{
    CircuitBreakerFact, CircuitState, ControlSurface, ExecutionPayload, RateLimiterFact,
    RateLimiterMode,
};
use obzenflow_core::event::vector_clock::VectorClock;
use obzenflow_core::event::ChainPayload;
use obzenflow_core::metrics::{ControlUnit, ControlUnitOwner};
use obzenflow_core::{web::SseFrame, StageId, StageKey};
use std::collections::{BTreeSet, HashMap};

#[derive(Clone, Default)]
pub(super) struct MiddlewareView {
    flow_id: Option<String>,
    flow_name: Option<String>,
    stage_names: HashMap<StageId, String>,
    writers: HashMap<ControlUnit, StageId>,
    circuit_breakers: HashMap<ControlUnit, CircuitBreakerSnapshot>,
    rate_limiters: HashMap<ControlUnit, RateLimiterSnapshot>,
    last_vector_clock: Option<VectorClock>,
}

pub(super) fn policy_unit(payload: &ExecutionPayload) -> Option<(&StageKey, &ControlSurface)> {
    match payload {
        ExecutionPayload::CircuitBreaker(fact) => Some((fact.unit(), fact.surface())),
        ExecutionPayload::RateLimiter(fact) => Some((fact.unit(), fact.surface())),
        _ => None,
    }
}

pub(super) fn fact_unit(
    stage_id: StageId,
    stage_name: &str,
    unit: &str,
    surface: &ControlSurface,
) -> ControlUnit {
    let owner = if unit == stage_name {
        ControlUnitOwner::Stage(stage_id)
    } else {
        ControlUnitOwner::Composite(unit.into())
    };
    ControlUnit {
        owner,
        surface: surface.clone(),
    }
}

fn unit_label(unit: &ControlUnit, stage_names: &HashMap<StageId, String>) -> Option<String> {
    match &unit.owner {
        ControlUnitOwner::Stage(stage_id) => stage_names.get(stage_id).cloned(),
        ControlUnitOwner::Composite(composite) => Some(composite.as_str().to_owned()),
    }
}

fn circuit_label(state: CircuitState) -> &'static str {
    match state {
        CircuitState::Closed => "closed",
        CircuitState::Open => "open",
        CircuitState::HalfOpen => "half_open",
    }
}
fn limiter_label(mode: RateLimiterMode) -> &'static str {
    match mode {
        RateLimiterMode::Normal => "normal",
        RateLimiterMode::Limiting => "limiting",
    }
}

impl MiddlewareView {
    pub(super) fn observe(&mut self, record: &ChainJournalRecord) {
        self.last_vector_clock = Some(record.envelope.provenance.journal.vector_clock.clone());
        let context = &record.envelope.provenance.event.flow_context;
        let stage_id = context.stage_id;
        self.stage_names
            .entry(stage_id)
            .or_insert_with(|| context.stage_name.clone());
        let ChainPayload::Execution(middleware) = &record.payload else {
            return;
        };
        if !matches!(
            middleware,
            ExecutionPayload::CircuitBreaker(_) | ExecutionPayload::RateLimiter(_)
        ) {
            return;
        }
        self.flow_id.get_or_insert_with(|| context.flow_id.clone());
        self.flow_name
            .get_or_insert_with(|| context.flow_name.clone());
        let Some((unit, surface)) = policy_unit(middleware) else {
            return;
        };
        let unit = fact_unit(stage_id, &context.stage_name, unit.as_str(), surface);
        let observed = (
            record.envelope.provenance.event.processing.event_time,
            record.local_sequence(),
        );
        match self.message(&unit, middleware) {
            Some(MiddlewareUpdate::CircuitBreaker(CircuitBreakerUpdate::StateChange {
                state_to,
                ..
            })) => {
                let state_to = state_to.to_owned();
                let entry = self.circuit_breakers.entry(unit.clone()).or_default();
                if entry
                    .state_updated_at_ms
                    .zip(entry.revision)
                    .is_none_or(|previous| observed > previous)
                {
                    entry.state = Some(state_to);
                    entry.state_updated_at_ms = Some(observed.0);
                    entry.revision = Some(observed.1);
                    self.writers.insert(unit, stage_id);
                }
            }
            Some(MiddlewareUpdate::RateLimiter(RateLimiterUpdate::ModeChange {
                mode_to, ..
            })) => {
                let mode = mode_to.to_owned();
                let entry = self.rate_limiters.entry(unit.clone()).or_default();
                if entry
                    .state_updated_at_ms
                    .zip(entry.revision)
                    .is_none_or(|previous| observed > previous)
                {
                    entry.mode = Some(mode);
                    entry.state_updated_at_ms = Some(observed.0);
                    entry.revision = Some(observed.1);
                    self.writers.insert(unit, stage_id);
                }
            }
            _ => {}
        }
    }

    pub(super) fn message<'a>(
        &'a self,
        unit: &ControlUnit,
        middleware: &'a ExecutionPayload,
    ) -> Option<MiddlewareUpdate<'a>> {
        Some(match middleware {
            ExecutionPayload::CircuitBreaker(event) => {
                let state_from = self
                    .circuit_breakers
                    .get(unit)
                    .and_then(|snapshot| snapshot.state.as_deref());
                MiddlewareUpdate::CircuitBreaker(match event {
                    CircuitBreakerFact::Opened {
                        cooldown_ms,
                        error_rate,
                        failure_count,
                        trigger,
                        observed_calls,
                        slow_call_rate,
                        slow_call_count,
                        last_error,
                        ..
                    } => CircuitBreakerUpdate::StateChange {
                        state_from,
                        state_to: "open",
                        context: CircuitTransition::Opened {
                            cooldown_ms: *cooldown_ms,
                            error_rate: *error_rate,
                            failure_count: *failure_count,
                            trigger: *trigger,
                            observed_calls: *observed_calls,
                            slow_call_rate: *slow_call_rate,
                            slow_call_count: *slow_call_count,
                            last_error: last_error.as_deref(),
                        },
                    },
                    CircuitBreakerFact::Closed {
                        success_count,
                        recovery_duration_ms,
                        ..
                    } => CircuitBreakerUpdate::StateChange {
                        state_from,
                        state_to: "closed",
                        context: CircuitTransition::Closed {
                            success_count: *success_count,
                            recovery_duration_ms: *recovery_duration_ms,
                        },
                    },
                    CircuitBreakerFact::HalfOpen {
                        test_request_count, ..
                    } => CircuitBreakerUpdate::StateChange {
                        state_from,
                        state_to: "half_open",
                        context: CircuitTransition::HalfOpen {
                            test_request_count: *test_request_count,
                        },
                    },
                    CircuitBreakerFact::StateChanged {
                        from_state,
                        to_state,
                        timestamp,
                        ..
                    } => CircuitBreakerUpdate::StateChange {
                        state_from: Some(circuit_label(*from_state)),
                        state_to: circuit_label(*to_state),
                        context: CircuitTransition::StateChanged {
                            timestamp: *timestamp,
                        },
                    },
                    _ => return None,
                })
            }
            ExecutionPayload::RateLimiter(RateLimiterFact::ModeChange {
                mode_from,
                mode_to,
                limit_rate,
                ..
            }) => MiddlewareUpdate::RateLimiter(RateLimiterUpdate::ModeChange {
                mode_from: limiter_label(*mode_from),
                mode_to: limiter_label(*mode_to),
                limit_rate: *limit_rate,
            }),
            _ => return None,
        })
    }

    fn measured_unit(
        &self,
        stage_id: StageId,
        unit: &StageKey,
        surface: &ControlSurface,
    ) -> ControlUnit {
        let stage_name = self
            .stage_names
            .get(&stage_id)
            .map_or(unit.as_str(), String::as_str);
        fact_unit(stage_id, stage_name, unit.as_str(), surface)
    }

    /// The caller has already selected these families by capture scope, owner,
    /// kind and subject. No measurement reads or changes a factual revision.
    pub(super) fn measurements(&mut self, packet: &ObservabilityContext) -> Vec<SseFrame> {
        let Some(stage_id) = packet.capture.observer.as_stage().copied() else {
            return Vec::new();
        };
        let timestamp_ms = packet.capture.observed_at_ms;
        let mut updates = Vec::new();
        for record in &packet.records {
            match record {
                ObservationRecord::CircuitBreakerSummary {
                    unit,
                    surface,
                    window_duration_s,
                    requests_processed,
                    requests_rejected,
                    consecutive_failures,
                    rejection_rate,
                    ..
                } => {
                    let totals = CircuitTotals {
                        requests_processed: Some(*requests_processed),
                        requests_rejected: Some(*requests_rejected),
                        consecutive_failures: Some(*consecutive_failures),
                        rejection_rate: Some(*rejection_rate),
                    };
                    let control_unit = self.measured_unit(stage_id, unit, surface);
                    let entry = self
                        .circuit_breakers
                        .entry(control_unit.clone())
                        .or_default();
                    if entry
                        .totals_observed_at_ms
                        .is_none_or(|latest| timestamp_ms >= latest)
                    {
                        entry.totals = Some(totals.clone());
                        entry.totals_observed_at_ms = Some(timestamp_ms);
                        self.writers.entry(control_unit).or_insert(stage_id);
                    }
                    updates.push((
                        Some((unit.to_string(), surface.clone())),
                        MiddlewareUpdate::CircuitBreaker(CircuitBreakerUpdate::Summary {
                            summary: CircuitSummary {
                                window_duration_s: *window_duration_s,
                                totals,
                            },
                        }),
                    ));
                }
                ObservationRecord::RateLimiterUtilisation {
                    unit,
                    surface,
                    utilization_percent,
                    events_in_window,
                    window_size_ms,
                } => {
                    let window = RateLimiterWindow {
                        utilization_pct: Some(*utilization_percent),
                        events_in_window: Some(*events_in_window),
                        window_size_ms: Some(*window_size_ms),
                    };
                    let control_unit = self.measured_unit(stage_id, unit, surface);
                    let entry = self.rate_limiters.entry(control_unit.clone()).or_default();
                    if entry
                        .window_observed_at_ms
                        .is_none_or(|latest| timestamp_ms >= latest)
                    {
                        entry.window = Some(window.clone());
                        entry.window_observed_at_ms = Some(timestamp_ms);
                        self.writers.entry(control_unit).or_insert(stage_id);
                    }
                    updates.push((
                        Some((unit.to_string(), surface.clone())),
                        MiddlewareUpdate::RateLimiter(RateLimiterUpdate::WindowUtilization {
                            window,
                        }),
                    ));
                }
                ObservationRecord::RateLimiterActivity {
                    unit,
                    surface,
                    window_ms,
                    delayed_events,
                    delay_ms_total,
                    delay_ms_max,
                    limit_rate,
                } => updates.push((
                    Some((unit.to_string(), surface.clone())),
                    MiddlewareUpdate::RateLimiter(RateLimiterUpdate::ActivityPulse {
                        window_ms: *window_ms,
                        delayed_events: *delayed_events,
                        delay_ms_total: *delay_ms_total,
                        delay_ms_max: *delay_ms_max,
                        limit_rate: *limit_rate,
                    }),
                )),
                ObservationRecord::BackpressureActivity {
                    window_ms,
                    delayed_events,
                    delay_ms_total,
                    delay_ms_max,
                    min_credit,
                    limiting_downstream_stage_id,
                } => updates.push((
                    None,
                    MiddlewareUpdate::Backpressure(BackpressureUpdate::ActivityPulse {
                        window_ms: *window_ms,
                        delayed_events: *delayed_events,
                        delay_ms_total: *delay_ms_total,
                        delay_ms_max: *delay_ms_max,
                        context: BackpressureContext {
                            min_credit: *min_credit,
                            limiting_downstream_stage_id: limiting_downstream_stage_id
                                .map(|stage| stage.to_string()),
                        },
                    }),
                )),
                _ => {}
            }
        }
        updates
            .into_iter()
            .map(|(unit, update)| {
                let (unit, surface) = unit.unzip();
                StudioMessage::MiddlewareMeasurements {
                    stage_id,
                    unit,
                    surface,
                    update,
                    timestamp_ms,
                    capture: packet.capture,
                }
                .frame(None)
            })
            .collect()
    }

    pub(super) fn snapshot_frame(&self, timestamp_ms: u64) -> Option<SseFrame> {
        if self.circuit_breakers.is_empty() && self.rate_limiters.is_empty() {
            return None;
        }
        let units: BTreeSet<_> = self
            .circuit_breakers
            .keys()
            .chain(self.rate_limiters.keys())
            .cloned()
            .collect();
        let middleware = units
            .iter()
            .filter_map(|unit| {
                let stage_id = match &unit.owner {
                    ControlUnitOwner::Stage(stage_id) => *stage_id,
                    ControlUnitOwner::Composite(_) => *self.writers.get(unit)?,
                };
                Some(StageMiddlewareSnapshot {
                    stage_id,
                    stage_name: self.stage_names.get(&stage_id).map(String::as_str),
                    unit: unit_label(unit, &self.stage_names),
                    surface: &unit.surface,
                    circuit_breaker: self.circuit_breakers.get(unit),
                    rate_limiter: self.rate_limiters.get(unit),
                })
            })
            .collect();
        Some(
            StudioMessage::MiddlewareSnapshot(MiddlewareSnapshot {
                timestamp_ms,
                flow_id: self.flow_id.as_deref(),
                flow_name: self.flow_name.as_deref(),
                vector_clock: self.last_vector_clock.as_ref(),
                middleware,
            })
            .frame(None),
        )
    }
}
