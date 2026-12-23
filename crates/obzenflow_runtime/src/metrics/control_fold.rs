// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::event::observability::{
    CircuitBreakerMeasurements, EffectCallMeasurements, RateLimiterMeasurements,
};
use obzenflow_core::event::payloads::execution_payload::{
    CircuitBreakerHealthClassification, CircuitState, RateLimiterMode,
};
use obzenflow_core::event::provenance::{CircuitBreakerAccounting, RateLimiterAccounting};
use obzenflow_core::event::CausalCoordinate;
use obzenflow_core::metrics::{AppMetricsSnapshot, ControlUnit};
use obzenflow_core::{StageId, StageKey};
use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Debug, Clone, Copy)]
pub(crate) struct ObservedState<S> {
    pub state: S,
    pub event_time: u64,
    pub writer: CausalCoordinate,
    pub sequence: u64,
}

impl<S> ObservedState<S> {
    fn supersedes(&self, current: &Self) -> bool {
        if self.writer == current.writer {
            self.sequence > current.sequence
        } else {
            self.event_time > current.event_time
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SeededUnits {
    pub breakers: BTreeSet<ControlUnit>,
    pub limiters: BTreeSet<ControlUnit>,
    pub retries: BTreeSet<(ControlUnit, StageId)>,
    pub several_callers: BTreeSet<ControlUnit>,
    pub calls: BTreeMap<ControlUnit, StageKey>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct UnitCounts {
    pub circuit_breaker: CircuitBreakerAccounting,
    pub rate_limiter: RateLimiterAccounting,
}

#[derive(Debug, Clone)]
struct Latest<T> {
    observed_at_ms: u64,
    value: T,
}

fn keep_latest<T>(
    several_callers: &BTreeSet<ControlUnit>,
    latest: &mut HashMap<ControlUnit, Latest<T>>,
    unit: ControlUnit,
    observed_at_ms: u64,
    value: T,
) {
    match latest.get_mut(&unit) {
        Some(current)
            if several_callers.contains(&unit) && current.observed_at_ms > observed_at_ms => {}
        Some(current) => {
            *current = Latest {
                observed_at_ms,
                value,
            }
        }
        None => {
            latest.insert(
                unit,
                Latest {
                    observed_at_ms,
                    value,
                },
            );
        }
    }
}

fn keep_superseding<S>(
    states: &mut HashMap<ControlUnit, ObservedState<S>>,
    unit: ControlUnit,
    observed: ObservedState<S>,
) {
    match states.get_mut(&unit) {
        Some(current) if !observed.supersedes(current) => {}
        Some(current) => *current = observed,
        None => {
            states.insert(unit, observed);
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct ControlFold {
    seeded: SeededUnits,
    breaker_state: HashMap<ControlUnit, ObservedState<CircuitState>>,
    limiter_mode: HashMap<ControlUnit, ObservedState<RateLimiterMode>>,
    breaker_measurements: HashMap<ControlUnit, Latest<CircuitBreakerMeasurements>>,
    limiter_measurements: HashMap<ControlUnit, Latest<RateLimiterMeasurements>>,
    rejection_rate: HashMap<ControlUnit, Latest<f64>>,
    window_utilization: HashMap<ControlUnit, Latest<f64>>,
    effect_calls: HashMap<ControlUnit, EffectCallMeasurements>,
}

impl ControlFold {
    pub(crate) fn seed(&mut self, units: SeededUnits) {
        for (unit, name) in &units.calls {
            self.effect_calls.insert(
                unit.clone(),
                EffectCallMeasurements::new(name.clone(), unit.surface.clone()),
            );
        }
        self.seeded = units;
    }

    pub(crate) fn seeded_retries(&self) -> &BTreeSet<(ControlUnit, StageId)> {
        &self.seeded.retries
    }

    pub(crate) fn observe_transition(
        &mut self,
        unit: ControlUnit,
        observed: ObservedState<CircuitState>,
    ) {
        keep_superseding(&mut self.breaker_state, unit, observed);
    }

    pub(crate) fn observe_mode(
        &mut self,
        unit: ControlUnit,
        observed: ObservedState<RateLimiterMode>,
    ) {
        keep_superseding(&mut self.limiter_mode, unit, observed);
    }

    pub(crate) fn observe_breaker_measurements(
        &mut self,
        unit: ControlUnit,
        observed_at_ms: u64,
        measurements: CircuitBreakerMeasurements,
    ) {
        keep_latest(
            &self.seeded.several_callers,
            &mut self.breaker_measurements,
            unit,
            observed_at_ms,
            measurements,
        );
    }

    pub(crate) fn observe_limiter_measurements(
        &mut self,
        unit: ControlUnit,
        observed_at_ms: u64,
        measurements: RateLimiterMeasurements,
    ) {
        keep_latest(
            &self.seeded.several_callers,
            &mut self.limiter_measurements,
            unit,
            observed_at_ms,
            measurements,
        );
    }

    pub(crate) fn observe_rejection_rate(
        &mut self,
        unit: ControlUnit,
        observed_at_ms: u64,
        rejection_rate: f64,
    ) {
        keep_latest(
            &self.seeded.several_callers,
            &mut self.rejection_rate,
            unit,
            observed_at_ms,
            rejection_rate,
        );
    }

    pub(crate) fn observe_window_utilization(
        &mut self,
        unit: ControlUnit,
        observed_at_ms: u64,
        window_utilization: f64,
    ) {
        keep_latest(
            &self.seeded.several_callers,
            &mut self.window_utilization,
            unit,
            observed_at_ms,
            window_utilization,
        );
    }

    pub(crate) fn observe_effect_calls(
        &mut self,
        unit: ControlUnit,
        measurements: EffectCallMeasurements,
    ) {
        match self.effect_calls.get_mut(&unit) {
            Some(current) if !measurements.supersedes(current) => {}
            Some(current) => *current = measurements,
            None => {
                self.effect_calls.insert(unit, measurements);
            }
        }
    }

    pub(crate) fn publish(
        &self,
        counts: &HashMap<ControlUnit, UnitCounts>,
        snapshot: &mut AppMetricsSnapshot,
    ) {
        snapshot.effect_calls.clone_from(&self.effect_calls);
        let no_counts = UnitCounts::default();
        let breakers: BTreeSet<&ControlUnit> = self
            .seeded
            .breakers
            .iter()
            .chain(self.breaker_state.keys())
            .chain(self.breaker_measurements.keys())
            .chain(self.rejection_rate.keys())
            .chain(
                counts
                    .iter()
                    .filter(|(_, counts)| !counts.circuit_breaker.is_empty())
                    .map(|(unit, _)| unit),
            )
            .collect();
        for unit in breakers {
            let facts = &counts.get(unit).unwrap_or(&no_counts).circuit_breaker;
            let measured = self
                .breaker_measurements
                .get(unit)
                .map(|latest| &latest.value);
            let state = self
                .breaker_state
                .get(unit)
                .map_or(CircuitState::Closed, |observed| observed.state);
            let reproduced_calls: u64 = facts.calls_by_health.values().sum();
            let reproduced_failures = facts
                .calls(CircuitBreakerHealthClassification::TransientFailure)
                .saturating_add(facts.calls(CircuitBreakerHealthClassification::PermanentFailure));
            let measured_total =
                |total: fn(&CircuitBreakerMeasurements) -> u64| measured.map_or(0, total);
            snapshot.circuit_breaker_state.insert(unit.clone(), state);
            snapshot.circuit_breaker_requests_total.insert(
                unit.clone(),
                measured_total(|m| m.requests_total).saturating_add(reproduced_calls),
            );
            snapshot.circuit_breaker_successes_total.insert(
                unit.clone(),
                measured_total(|m| m.successes_total)
                    .saturating_add(facts.calls(CircuitBreakerHealthClassification::Success)),
            );
            snapshot.circuit_breaker_failures_total.insert(
                unit.clone(),
                measured_total(|m| m.failures_total).saturating_add(reproduced_failures),
            );
            snapshot.circuit_breaker_slow_total.insert(
                unit.clone(),
                measured_total(|m| m.slow_total).saturating_add(facts.slow_total),
            );
            snapshot.circuit_breaker_opened_total.insert(
                unit.clone(),
                measured_total(|m| m.opened_total).saturating_add(facts.opened_total),
            );
            if let Some(measured) = measured {
                snapshot
                    .circuit_breaker_rejections_total
                    .insert(unit.clone(), measured.rejections_total);
                snapshot
                    .circuit_breaker_consecutive_failures
                    .insert(unit.clone(), measured.consecutive_failures);
                for (state, seconds) in [
                    (CircuitState::Closed, measured.time_closed_seconds),
                    (CircuitState::Open, measured.time_open_seconds),
                    (CircuitState::HalfOpen, measured.time_half_open_seconds),
                ] {
                    snapshot
                        .circuit_breaker_time_in_state_seconds_total
                        .insert((unit.clone(), state), seconds);
                }
            }
            if let Some(rejection_rate) = self.rejection_rate.get(unit) {
                snapshot
                    .circuit_breaker_rejection_rate
                    .insert(unit.clone(), rejection_rate.value);
            }
        }

        let limiters: BTreeSet<&ControlUnit> = self
            .seeded
            .limiters
            .iter()
            .chain(self.limiter_mode.keys())
            .chain(self.limiter_measurements.keys())
            .chain(self.window_utilization.keys())
            .chain(
                counts
                    .iter()
                    .filter(|(_, counts)| !counts.rate_limiter.is_empty())
                    .map(|(unit, _)| unit),
            )
            .collect();
        for unit in limiters {
            let facts = &counts.get(unit).unwrap_or(&no_counts).rate_limiter;
            let measured = self
                .limiter_measurements
                .get(unit)
                .map(|latest| &latest.value);
            let mode = self
                .limiter_mode
                .get(unit)
                .map_or(RateLimiterMode::Normal, |observed| observed.state);
            snapshot.rate_limiter_mode.insert(unit.clone(), mode);
            snapshot.rate_limiter_delayed_total.insert(
                unit.clone(),
                measured
                    .map_or(0, |m| m.delayed_total)
                    .saturating_add(facts.delayed_total),
            );
            snapshot.rate_limiter_delay_seconds_total.insert(
                unit.clone(),
                measured.map_or(0.0, |m| m.delay_seconds_total)
                    + facts.delay_ms_total as f64 / 1000.0,
            );
            if let Some(measured) = measured {
                snapshot
                    .rate_limiter_events_total
                    .insert(unit.clone(), measured.events_total);
                snapshot
                    .rate_limiter_tokens_consumed_total
                    .insert(unit.clone(), measured.tokens_consumed_total);
                snapshot
                    .rate_limiter_bucket_tokens
                    .insert(unit.clone(), measured.bucket_tokens);
                snapshot
                    .rate_limiter_bucket_capacity
                    .insert(unit.clone(), measured.bucket_capacity);
                snapshot
                    .rate_limiter_utilization
                    .insert(unit.clone(), measured.utilization);
            }
            if let Some(window_utilization) = self.window_utilization.get(unit) {
                snapshot
                    .rate_limiter_window_utilization
                    .insert(unit.clone(), window_utilization.value);
            }
        }
    }
}
